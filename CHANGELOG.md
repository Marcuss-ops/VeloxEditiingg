## [1.4.104] - 2026-12-27

### Fixed

- Asset prewarm route now receives the Master’s validated configuration during bootstrap, so HTTPS `source_uri` validation uses the configured SSRF policy instead of rejecting every source because the independently wired handler had a nil config. Route registration fails closed when configuration is absent; the existing URL, host, port and credential checks remain enabled.

### Verified

- Pipeline route tests cover authorized and unauthorized source origins, alternate ports, URL credentials, canonical `velox-asset` references, DriveFileID compatibility, pre-dispatch rejection, durable `request_id` readback, and missing-config startup failure.
- PREPARE idempotency lookup and FINALIZE replay handling remain covered by their existing regression tests.

## [1.4.103] - 2026-12-26

### Fixed

- Final output verification now reads container/audio metadata without frame counting, then independently counts exact frames on the video stream only. This avoids counting audio frames during the expensive long-form final probe while preserving the exact video-frame check and fail-closed profile validation.

### Evidence

- Master DB: Whack100 v23 (`job_ba1a6794dfe60ac7`, Worker v1.4.100) spent 143 s in prefetch before acceptance; its worker attempt took 307.168 s, including 300.007 s in `output_validation`, near the five-minute probe deadline. This identifies final output validation as the dominant measured cost for that run.
- The 24 Dec batch sample contains a lease expiry and an asset-bridge 404. The Master now has the 15 s stale-offer reconciliation and terminal asset-admission filtering; the batch producer must still mark longform jobs with `lane=longform` for the Master lane cap to apply.

## [1.4.102] - 2026-12-24

### Changed

- ARCH-01..08 architecture refactors: split `GetSubmittedJob` into projection/orchestration helpers; split placement into reconcile/select/claim-offer; split `buildModules` into asset/enqueuer/delivery/registration constructors; moved direct publication SQL behind `SQLiteStore` transactionally; centralized `CompiledRenderPlanV2Present` in `shared/contract`; split runtime finalization steps and preparation-gate evaluation; introduced `withImmediateTx` for admin assembly recovery; removed package-global semaphores in favor of per-Handlers/per-middleware gates.
- Fixed `Fail` job transition placeholder/argument mismatch exposed by the outbox hardening test.
- Regenerated golden route table for the admin asset unquarantine route.

### Added

- LEAN-09 asset quarantine completion: `AssetQuarantineRepository` on the SQLite asset store (3 failures / 15 min trips a 15-minute quarantine, sliding window reset, TTL expiry, GC via `VELOX_QUARANTINE_GC_DAYS`, operator release). Admission returns `asset_quarantined` with the original reason; prefetch skips quarantined assets with `SkipAssetQuarantined`; admin endpoint `POST /api/v1/admin/assets/:asset_id/unquarantine` (adminAuth, audit logged).
- LEAN-08 lane enforcement + metrics: `lane` persisted on `jobs` from intake payload (`default|longform`), master-side `VELOX_MAX_CONCURRENT_LONGFORM` cap enforced at offer time (`lane_capacity` release reason), and `velox_queue_lane_depth{lane,state}` / `velox_queue_lane_active{lane}` gauges with catalog definitions.
- LEAN-05: offer acknowledgement timeout reduced to 15 seconds so stale offers are released sooner.

### Fixed

- Admission preflight now records deterministic rejection failures in the asset quarantine ledger and reports `asset_quarantined` distinct from `asset_not_ready`.

### Fixed

- LEAN-03: runtime finalization failure now persists `error_code`, `last_error` and `completed_at` on the job row; `Fail` emits `error_code` in its `job_failed` event; migration 204 backfills historical FAILED jobs and indexes `(job_id, event)`.
- LEAN-01: a finalized asset not yet registered but referenced by the finalize runtime bindings now enters the bounded pending-asset wait instead of failing the job; terminal admission rejection maps to `FINALIZE_ADMISSION_REJECTED` and `finalize_commit_rejected`.
- LEAN-02: compiled plan source-window bounds are validated at submit (`PLAN_SOURCE_RANGE_OUT_OF_BOUNDS` / `PLAN_BOUNDS_REJECTED`) before a job row, prefetch reservation or worker lease exists.
- LEAN-04: future-asset prefetch plans are content-addressed and identical refreshes no longer re-send or re-journal `prefetch.future_plan_sent`.
- LEAN-05: every released task offer now records `lease.offer_released` with a reason (backpressure, invalid plan, payload encode, stale/cancelled, session replaced, worker rejected).
- LEAN-06: the prefetch planner skips candidates whose assets are terminally unadmitted (`asset_not_registered`, `asset_blob_missing`, `asset_not_ready`), preventing guaranteed asset-bridge 404 downloads.
- LEAN-07: `prefetch.*` journal rows are pruned after 7 days (`PrunePrefetchEvents`) alongside the existing job-event retention; daily backup prune systemd units added.
- LEAN-08: `lane` accepted and validated at intake (`default|longform`), `VELOX_MAX_CONCURRENT_LONGFORM` config (default 2), migration 205 adds `jobs.lane` + index, benchmark plan added.
- LEAN-09: quarantined assets surface a distinct `asset_quarantined` admission issue; migration 205 adds the `asset_quarantine` ledger table.

## [1.4.101] - 2026-12-24

### Added

- Worker task receipts now include a distinct `output_validation` phase with measured duration and failure details; the Master M2M status response exposes the latest 100 worker phases under `worker_timing.phases`.

### Added

- TP-09 Master observability: `/health` and `/ready` now expose `service` (`dataserver`), `routes_hash` (deterministic hash of the mounted Gin route table) and route-derived `capabilities`; the new `internal/routesurface` package is the single source of truth and is covered by router↔capabilities consistency tests.
- Boot self-check: the Master refuses to report `/ready` 200 and logs an explicit error when a required contract route (`POST /api/v1/jobs/pre`, `POST /api/v1/jobs/:id/finalize`, `POST /api/v1/assets/prewarm`) is not mounted.
- Producer↔Master contract version handshake: `X-Velox-Contract-Version` is echoed on every response and an unsupported version is rejected with a typed `unsupported_contract_version` (412) instead of a generic 404. `OPTIONS /api/v1/jobs/:id/finalize` is now mounted for deploy probes.
- Post-deploy verification script `scripts/operator/verify-master-deploy.sh` (wired into `deploy-production.sh`): checks `/health` version+commit and OPTIONS on prewarm/PREPARE/FINALIZE/capabilities, failing the deploy on any 404.
- TP-10 derived state: `state_snapshot` projected from the immutable job event journal (last valid event per phase wins), single `primary_block` with `since`/`source_event`, explicit `finalize_commit_rejected` cause with `plan_hash`/`idempotency_key`/`master_version`, SHA-based `prepared_assets`/`required_assets`, and `prefetch_issue` with `observed_at` plus stale expiry after 15 minutes.
- JF-03: Master polling now exposes `cancelled_by` and `cancelled_at` alongside `cancel_reason`/`cancel_source`, and a successful owner cancellation records a single `REMOTE_JOB_CANCELLED` event.

### Fixed

- FINALIZE finalize-key plan comparison now uses a canonical (key-order/whitespace independent) plan hash, so an upgrade that re-serializes an unchanged plan no longer fails with `idempotency_key_reused` (regression test in `renderfingerprint`).
- FINALIZE now waits for Worker media evidence when a Producer-bound final audio asset is not yet in the Master catalog; the plan binding alone never satisfies admission, and invalid or missing asset bindings are reported before task graph commit.
- Runtime asset PREPARE expires after 45 minutes without durable prefetch or lease activity, so long but progressing preparation is not failed by its total age.
- Worker spool readiness replays are idempotent only when the persisted SHA-256 and size match, avoiding false CAS failures while rejecting changed output identity.

## [1.4.99] - 2026-12-23

### Fixed

- FINALIZE now waits for Worker media evidence when a Producer-bound final audio asset is not yet in the Master catalog; the plan binding alone never satisfies admission, and invalid or missing asset bindings are reported before task graph commit.
- Runtime asset PREPARE expires after 45 minutes without durable prefetch or lease activity, so long but progressing preparation is not failed by its total age.
- Worker spool readiness replays are idempotent only when the persisted SHA-256 and size match, avoiding false CAS failures while rejecting changed output identity.

## [1.4.97] - 2026-12-23

### Fixed

- Retain the plan-derived frame count after an infrastructure ffprobe failure when the copy-only native sidecar omits its aggregate frame counter; any non-zero counter that disagrees with the plan remains rejected.

## [1.4.96] - 2026-12-23

### Fixed

- Preserve native muxer-certified output metadata when the independent final ffprobe is killed or times out under host pressure, provided the muxed frame count matches the compiled render plan. Deterministic probe failures remain rejected.

## [1.4.95] - 2026-12-22

### Fixed

- Allow the same task's durable FINALIZE commit to persist its certified, transformed render-plan hash while continuing to reject idempotency-key reuse across jobs/tasks and uncommitted plan changes.


## [1.4.93] - 2026-12-21

### Added — job-phase metrics, in-flight transfer repair, limiter enforcement tests

- `velox_job_phase_duration_seconds{phase,outcome}` exports the durable `job_phase_timings` rows (master intake phases and worker lifecycle phases) with closed label vocabularies; job/task/plan identifiers never become labels.
- Migration `203_repair_orphaned_transfer_evidence.sql` re-derives download-evidence transfer rows that migration 199 dropped for legacy downloads without a task binding, using only the job's own `job_asset_refs` bridge (cache hits still require a `MEDIA_VERIFIED` identity).
- Worker `phaseLimiter` concurrency tests pin peak concurrency equal to the configured slots (1/2/3), cancelled-waiter safety, `SetMax` wake-up and `capacitySnapshot` parity.

### Fixed

- Audio admission treats an unknown track count (`0`, evidence written before the field existed) as unknown rather than ambiguity, so historical rows are not blocked forever, while a measured multi-track container is terminally `REJECTED audio_track_ambiguous` until the plan names its track. Recovery accepts `audio_track_count <= 1` and shares the same profile comparison.
- Tickets 02/04/07 and the index are updated to the delivered state; the only remaining items are operational (Worker 57 concurrency benchmark, Producer 77 lookup-before-retry).

## [1.4.92] - 2026-12-21

### Fixed — media verification, audio admission and asset-evidence parity

- Worker media verification again admits still images: the positive-duration requirement now applies only to timed audio/video streams, so image prefetch evidence verifies as before v1.4.91.
- Verified-probe cache is probe-level aware and coalesces concurrent identical probes. A metadata sidecar hit never satisfies an exact request, an exact entry satisfies both, and a cancelled follower no longer aborts the shared probe.
- Audio admission distinguishes unverified media (`worker_media_metadata_unverified`) from verified media with unknown sample rate/channels/track count (`worker_audio_facts_missing`); an unknown value is never assumed to be 48 kHz stereo.
- `/prefetch` download records keep the manifest/logical asset id and expose the physical content id as the source alias, and still list transfers for jobs that predate the required-asset manifest.
- Store and admission tests now pin verified audio facts, shared-transfer retention (a progress message never deletes another job's references) and job-scoped recovery reconciliation.

## [1.4.91] - 2026-12-21

### Added — recover M2M job receipts by idempotency key

- Add an ownership-scoped, read-only lookup so producers can recover the canonical job ID after a lost submission or PREPARE response without sending a duplicate request.
- Document the lookup endpoint and its indistinguishable cross-client 404 behavior in the M2M API contract.
- Preserve verified worker media identity when stale or incomplete asset events arrive; an explicit rejected probe still blocks reuse.

## [Unreleased] - 2026-12-19

## [1.4.90] - 2026-12-21

### Fixed — reconcile logical assets with verified physical transfers

- Backfill historical verified worker transfers into the logical required-asset relation so repeated asset identities resolve to one physical transfer without losing scene-level usage.
- Preserve the sparse legacy migration fixture's pre-existing transfer tables so later schema upgrades run against the schema they claim to have applied.
- Worker audio prefetch evidence now requires and reports sample rate and channel count; metadata-only FFprobe remains separate from exact final-output certification.
- PREPARE emits phase timings with shared run/job correlation fields for stalled intake diagnosis.

## [1.4.89] - 2026-12-19

### Fixed — accept finer MP4 output time bases during assembly validation

- Independent output validation accepts an MP4 track time base that is equal to or finer than the canonical profile time base. The packet-copy muxer's 1/1,000,000 time base preserves at least the precision of the requested 1/90,000 profile; coarser or invalid time bases remain rejected.

## [1.4.88] - 2026-12-19

### Fixed — permit a bounded audited recovery after runtime retries are exhausted

- Tracked assembly recovery now permits up to three additional operator-triggered attempts after the automatic retry budget. Each attempt still requires the exact persisted plan, verified assets, complete dependencies, no existing ready output, and a distinct idempotency key recorded in the audit log.

## [1.4.87] - 2026-12-19

### Fixed — allow bounded full-frame validation of long-form assembly output

- Worker output validation uses a five-minute bounded ffprobe timeout for its independent `-count_frames` pass. This prevents valid long-form videos from failing after assembly solely because the previous 30-second probe deadline expired; caller cancellation still stops the probe immediately.

## [1.4.86] - 2026-12-19

### Fixed — preserve a fresh certified plan receipt during assembly recovery

- Admin recovery now signs and verifies a receipt for the exact persisted assembly plan, then writes it into the task spec in the same transaction that requeues the task. The receipt binds worker-probed `final-fragment-*` identities through the plan hash; the Worker still probes each exact local file before packet-copy assembly. Unclassified videos without a source certificate remain ineligible for a receipt.

## [1.4.85] - 2026-12-19

### Fixed — probe worker-owned final fragments before packet-copy assembly

- When a signed legacy plan omits `extradata_sha256` for a `final-fragment-*` video, Worker 57 now probes the exact SHA/size-verified local bytes with LibAV and checks the canonical stream identity, timestamp origin, frame count, duration and keyframe evidence. Strict plan validation runs again before native muxing; mismatched or unprobeable fragments remain rejected.

## [1.4.84] - 2026-12-19

### Fixed — trim certified packet-copy windows at exact frame boundaries

- Canonical H.264 source windows may now end inside a GOP when their start is a certified keyframe and the CFR frame count and duration match exactly. The native packet mux clamps packet timestamps and durations to that boundary; windows with mismatched frame counts remain rejected.

## [1.4.83] - 2026-12-19

### Fixed — recover worker-probed canonical fragments without persisted extradata hash

- Failed assembly recovery now admits prepared `final-fragment-*` videos from fresh worker-probed SHA/size and measured H.264 MP4 metadata when dimensions, canonical profile, keyframe/GOP claims, frame count, and measured duration agree. An omitted plan extradata hash no longer blocks recovery; a supplied hash must match the canonical profile.

## [1.4.82] - 2026-12-19

### Fixed — recognize versioned assembly executor during tracked recovery

- Admin recovery now recognizes both the legacy assembly executor ID and its `@1` versioned form in persisted tasks and specs, allowing eligible failed assemblies to be requeued without weakening manifest or asset validation.

## [1.4.81] - 2026-12-19

### Fixed — derive validated video metadata from registered certificates

- When the accepted plan predates worker certification, final admission now fills the private validation copy with width, height, profile, frame count, GOP, extradata, and duration from the exact registered certificate. Persisted plan bytes remain unchanged.

## [1.4.80] - 2026-12-19

### Fixed — retain source certificates on worker-rendered fragment IDs

- Plans can contain prepared fragments that also have a registered source certificate. Admission now prefers that exact SHA/size-bound certificate and uses worker-probed media identity only when the certificate is absent.

## [1.4.79] - 2026-12-19

### Fixed — admit certified sources and worker-rendered fragments during assembly recovery

- Recovery now binds an accepted video plan to the exact source certificates in the Master registry, even when the producer plan predates certificate enrichment. Prepared `final-fragment-*` videos are admitted only with fresh worker-probed identity and matching video metadata.
- Assembly recovery compares the original editorial plan and asset identities while allowing only certificate-derived media enrichment. It verifies source certificates and worker-owned prepared fragments before persisting the required-asset manifest or requeueing assembly.

## [1.4.78] - 2026-12-19

### Fixed — persist required runtime assets and recover assembly safely

- Job acceptance now writes the compiled plan's immutable required-asset manifest in the same transaction as the job and task. Recovery verifies it against the original accepted plan, exact video source certificates, and fresh worker-probed media evidence, then reconciles `job_asset_refs` from completed hash-verified transfers without treating missing telemetry as missing assets.
- The tracked assembly recovery flow can backfill the manifest for eligible legacy jobs, clear stale `runtime_assets_pending` state, refresh the task spec hash, and requeue only assembly after the handler has revalidated every required asset.
- Worker asset prewarm now probes cache hits and sends measured media metadata to the Master. The Master stores this evidence before recording the prewarm as ready, allowing a fresh audio-only MP4 proof without downloading or rendering assets again.

## [1.4.77] - 2026-12-19

### Fixed — classify audio-only MP4 media from its verified streams

- Worker prefetch evidence now classifies audio-only files by their probed
  streams even when the `.mp4` container MIME is `video/mp4`. This lets
  FINALIZE validate AAC `final_audio` against measured duration and audio
  metadata without accepting files that lack an audio stream.

## [1.4.76] - 2026-12-19

### Fixed — keep FINALIZE durable while worker assets are verified

- Runtime FINALIZE now persists `WAITING_ASSETS` and a list of missing asset IDs when the worker reports an active transfer or a worker-owned media identity whose metadata is not yet verified. The durable queue retries admission after a short delay, and job status exposes `finalization_status` and `missing_assets`.
- Worker-owned asset identity and transfer state are distinct from media proof. Audio/video and worker-owned images remain pending until verified media metadata is available; transfer progress alone never admits them.
- The worker catalog now stores a content revision, kind, measured duration, probe facts, and a master-derived `MEDIA_VERIFIED` status. Worker 57 sends the existing verified prefetch metadata over the backward-compatible lifecycle message; Master admits audio only when SHA/size, duration, format, codec, and an audio stream match, and admits images only with verified format and dimensions.

## [1.4.75] - 2026-12-18

### Fixed — admit worker-certified video sources during FINALIZE

- Runtime FINALIZE now admits a video source through its persisted worker
  certificate, which binds the verified SHA-256, byte size, and duration, even
  when the source has no Master-owned row in `assets`. Audio, images, and other
  non-video inputs continue to require the normal asset-registry preflight.

### Changed — keep native golden E2E off automatic self-hosted runs

- The resource-intensive golden E2E now runs only by manual dispatch on its
  self-hosted Fedora runner. Matrix profiles execute serially, with Go limited
  to two processors and native video-engine builds to one job, so normal code
  pushes cannot unexpectedly compile the full video stack on the operator host.

### Fixed — fail closed when video certification registry is not wired

- Configured Master handlers now reject video plans with a retryable
  `VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE` response when the live Worker
  registry is missing. Test-only handlers without production configuration
  retain their isolated fixture behavior. A missing bootstrap dependency can
  no longer bypass certificate and capability admission. Video intake also
  requires at least one live Worker advertising the packet-copy assembly
  executor; missing assembly capacity returns `VIDEO_ASSEMBLY_UNAVAILABLE`.

### Changed — make preparation lease limits configurable

- Master preparation now reads `VELOX_PREPARATION_NO_PROGRESS_TIMEOUT`
  (default `120s`) and `VELOX_PREPARATION_MAX_DURATION` (default `60m`) from
  the validated runtime configuration and passes them into the gRPC lease
  renewal gate. Invalid or non-positive values fail configuration validation;
  active values are included in the startup configuration snapshot.
- The limits remain scoped to asset preparation; real Worker 57 transfer,
  checkpoint recovery, and stale-executor fencing remain open acceptance work.

### Fixed — make job validation share the submit preflight

- `/api/v1/jobs/validate` now uses the same canonical dry-run path as job
  submission, including runtime asset URL/SSRF checks before intake. Dry-run
  requests and successful validation remain free of job/task/forwarding rows.
- Producer 77 adoption and live certificate/receipt coverage remain open.

### Fixed — require independent output verification before artifact registration

- Video artifact registration now rejects muxer-only metadata and reuses only
  the `ffprobe` evidence produced by the output-validation gate. This prevents
  a future caller from bypassing the independent frame/profile check while
  avoiding a duplicate full-file probe for already verified output.

### Fixed — preserve READY artifact retention during Master env resolution

- The OpenBao resolver now materializes `VELOX_RETENTION_ARTIFACT_READY_DAYS`
  with the existing default of `0`. Local Master rollouts retain an explicit
  operator value instead of silently dropping it; the resolver test pins both
  the default and an explicit one-day retention setting.

### Test — exercise slow preparation beyond the previous lease TTL

- Added a deterministic 2 GiB bounded-memory transfer simulation that advances
  a fake clock by 15 seconds per persisted progress checkpoint. It runs past the
  previous 120-second TTL and asserts that progress prevents premature expiry.
  A real Worker 57 slow-transfer/restart test remains a production acceptance
  item; this unit test does not claim network or checkpoint recovery coverage.

### Added — M2M content-addressed asset ingress

- Added `POST /api/v1/cas/missing` and streaming
  `PUT /api/v1/cas/blobs/:sha256?kind=...` for the Producer-to-Master CAS path.
  The batch check confirms registry status, immutable size, and local-file
  presence without rereading warm blobs. Uploads use the asset service's CAS
  staging and validation path, enforce declared SHA-256 and size, and are
  idempotent for a ready local entry. A missing blob for an otherwise READY
  registry row is returned as missing and can be restored only after the
  re-upload passes validation and matches the immutable SHA-256/size identity.
  Quarantined rows and inconsistent non-missing storage still return a
  conflict requiring operator reconciliation.
- Producer 77 still needs to adopt the batch check and upload during rendering;
  manifest freeze and end-to-end warm-CAS timing remain open.

### Changed — configure Worker speculative prewarm concurrency

- Added `asset_prewarm_concurrency` / `VELOX_ASSET_PREWARM_CONCURRENCY`, with a
  safe default of 2 and a validated range of 1..12. The default on Worker 57 is
  unchanged; benchmark 1/2/4/8/12 before tuning the deployed config.

### Changed — serve job capabilities from the live worker snapshot

- `GET /api/v1/jobs/capabilities` no longer hydrates session, capacity, and
  scorecard rows from SQLite. It reads the in-memory heartbeat snapshot and
  excludes disconnected/stale workers. Stream teardown only demotes the matching
  session, so an old connection cannot hide a replacement worker.
- Codec compatibility across every segment remains open; this removes I/O from
  the endpoint but does not expand the accepted stream-copy profile matrix.

### Added — bounded job status long polling

- Added `GET /api/v1/jobs/:id/status?wait=...` with a 25-second maximum wait,
  ownership-scoped reads, 500 ms polling, and a 64-waiter process limit. Waits
  release DB resources between reads, honor client cancellation, and return 429
  with `Retry-After` when full; the existing full-receipt GET remains available.
- Producer 77 still needs to adopt the endpoint. Existing `/validate` dry-run
  remains unchanged and is already tested as side-effect free.

### Fixed — expire stalled Master preparation leases

- Master lease renewals now inspect the live runtime for the exact task,
  attempt, worker, and lease identity. Asset preparation phases expire after
  120 seconds without progress or 60 minutes absolute; active download
  progress keeps a slow transfer alive. Assembly and publishing are excluded.
- Expiry refuses renewal and queues `cancel_job`; normal result ingestion owns
  Task/Attempt/parent state convergence, and the existing reconciler handles a
  worker that cannot acknowledge cancellation. Cancellation commands use a
  stable task/lease key, so repeated renewal messages do not grow the outbox.
  This initial enforcement has focused unit coverage; the deliberately slowed
  2 GB transfer and resume-from-checkpoint integration scenarios remain rollout
  requirements.

### Fixed — certify every copy-only source before final assembly

- FINALIZE now asks a worker to inspect the complete bytes for every video
  source missing current certificate evidence, including ordinary compiled
  clips as well as Drive stock. This is a read-only probe; neither Master nor
  worker normalizes, encodes, or re-encodes media.
- Source-certification failures report affected segment IDs, source asset ID
  and SHA-256, required profile, and the observed versus required H.264
  signature. The worker's copy assembler retains its own fail-closed guard.
- Removed the early plan-shape rejection of missing `extradata_sha256`;
  missing evidence is resolved by probing actual bytes before FINALIZE, and an
  incompatible source is rejected before assembly.

### Fixed — explain packet-copy source incompatibility

- Source certification now reports the exact canonical-profile fields that do
  not match, including the observed and required H.264 `extradata_sha256`.
  Incompatible inputs still fail closed before assembly; the packet-copy
  contract and output quality are unchanged.

### Fixed — certify stock-pool sources before expanding timeline slots

- The Master now snapshots the selected pool members and certifies their source
  media before expanding stock slots. Expansion uses the persisted selection
  after certificates are attached, so source offsets align with verified
  keyframes instead of estimates derived from folder metadata.

### Changed — retire legacy video preparation and slice executors

- New FINALIZE operations no longer publish `video.prepare.window.v1` tasks;
  retry and cache reuse paths that could requeue or publish those tasks are
  removed. New V2 jobs use source certification followed by
  `video.assemble.copy.v1`.
- The worker no longer registers or advertises `video.prepare.window.v1` or
  `video.assemble.slice.v1`, and rejects offers for those IDs. Historical task
  and attempt records and their read/inspection contracts remain intact.
- Post-rollout Master audit found no active legacy tasks after terminalizing
  the two abandoned pre-cutover slice jobs.
  The two successful jobs after the Master cutover used copy assembly only.
- Final worker runtime removal landed on `main` as `87bde607` after producer
  cutover. The signed worker digest
  `ghcr.io/marcuss-ops/velox-worker@sha256:3f6f4ed7cb7bd4d319101a6b453f85fad5d3600e80696da6b773953a3804c854`
  was deployed to `host_57_129_132_133`; readiness and Level-D smoke passed.
  It advertises only `video.assemble.copy.v1` and `video.source.certify.v1`.
  Two abandoned pre-cutover slice jobs were cancelled transactionally with
  their task and attempt history retained; no active retired tasks remain.

### Security — remove unauthenticated sparse source preparation

- Removed the `VELOX_SPARSE_SOURCE_FETCH` path from the retired
  `video.prepare.window.v1` executor. Partial source reads are available only
  through direct assembly with certificate-backed block SHA-256 verification;
  no window-preparation runtime remains.

### Architecture — store source certificates independently of media blobs

- Added the `video_source_certificates` registry keyed by source SHA-256 and
  preparation revision. Source evidence no longer needs an asset/blob foreign
  key; registration checks immutable facts and allows a compare-and-swap upgrade
  for authenticated block hashes. The certificate-only task/result path commits
  source evidence through the fenced completion transaction.
- FINALIZE reuses source certificates in the same job, binds discovered
  SHA/size into the canonical plan, and hashes that plan before dispatch.
  Compatible windows go directly to packet-copy assembly; no preparation
  fragment is produced or registered.
- Added the explicit `video.source.certify.v1` task contract and worker executor.
  It requires a complete verified source and returns certificate evidence with
  no media outputs. The Master accepts that evidence only through an
  attempt/lease/revision-fenced idempotent completion transaction. FINALIZE
  now deduplicates certification by immutable source identity, schedules one
  artifact-free task per missing source, and reuses the committed evidence in
  that same job before publishing the canonical assembly plan. New FINALIZE
  requests refuse to create intermediate window MP4s when direct certification
  cannot prove the requested cut; persisted legacy payloads remain readable for
  audit, but are not requeued or dispatched. Transient source download, probe,
  and hash failures use the existing bounded, fenced retry path.
- The M2M capabilities response now advertises
  `video_source_certification.v1` only when a connected worker registers that
  executor. New cold video downloads compute full SHA-256 and optional 1 MiB
  block digests in the same complete-file verification pass; the authenticated
  block index is stored beside the immutable cache blob and reused by source
  certification. Existing cache entries without the index use the verified
  full-file fallback. Sources over 1 GiB omit optional block evidence and use
  complete downloads.
- Source certificates now use the LibAV engine for a complete packet walk and
  frame decode instead of trusting the container's optional `nb_frames` hint
  or spawning FFprobe. The native probe returns codec/profile, extradata hash,
  exact decoded frame count, rational timebase and origin, both frame-rate
  rationals, and packet keyframe timestamps. The worker rejects incomplete
  evidence and inconsistent frame rates; source certificates retain the
  verified zero-origin and average-rate facts. Probe cache revision 5
  invalidates older entries.
- The cold source inspection now obtains exact decoded-frame counts and packet
  keyframe timestamps in one in-process LibAV pass; it no longer performs a
  separate keyframe-only probe followed by a second full frame-count process.
- Window planning uses the reconciled SHA-256 and size from runtime source
  bindings. New V2 work creates certification and copy-assembly tasks only;
  retired window-fragment tasks are not generated or requeued.

### Performance — fetch authenticated source ranges for direct assembly

- Full-source certificates may carry SHA-256 hashes for fixed 1 MiB blocks,
  generated while confirming the complete source digest. The existing source
  registry can upgrade a certificate that predates block evidence and rejects
  conflicting source or block facts.
- Cold allowlisted HTTPS video assets with this evidence and only certified direct source
  windows are assembled from authenticated MP4 metadata and sample ranges.
  Warm complete assets remain preferred; unsupported ranges fall back to the
  full resolver and its complete SHA check.
- Sparse assembly inputs stay private to dispatch, skip complete-asset cache
  leases, require authenticated-range evidence, and are deleted after execution.
  Sources larger than 1 GiB and sources without block evidence retain full fetch.
- Authenticated 1 MiB range blocks are now verified and written directly into
  the private sparse staging file destined for the muxer. This removes the
  separate temporary verified-block cache and the later copy into a second
  sparse file. Only authenticated blocks are materialized; bytes elsewhere
  remain holes, and a failed block never publishes the staging file.
- Probe results from sparse bindings bypass both probe caches; the probe-index
  revision invalidates old entries that did not record byte completeness.
- Native packet-copy assembly checks the H.264 NAL unit at the exact source
  boundary and requires IDR, even when MP4 marks a packet as a generic keyframe.
- Verification: worker media-range, worker resolver/executor, shared contract,
  source-registry and SQLite ordering regressions pass. Production performance
  measurement remains pending deployment.
- Verification: DataServer pipeline/assets/completion/gRPC affected suites and
  worker resolver/executor/cache suites pass locally. Live cold/warm render
  measurements and deployment verification remain pending an authorized
  production window.

### Added — reusable source certificates and certified stock cuts

- Full verified worker sources can emit versioned source evidence tied to SHA,
  size, exact frame count, canonical profile/revision and source keyframe index.
  Sparse files cannot produce full-source certificates. Unknown frame counts and
  non-zero presentation origins retain window preparation.
- Source evidence is preserved on warm fragment reuse and registered in the
  existing source registry after independent fragment verification. FINALIZE
  resolves it in batch before stock selection and dependency planning, enabling
  subsequent renders to bypass intermediate window tasks and transfers.
- Deterministic stock selection prefers certified candidates; consecutive stock
  slots advance to the next certified keyframe after mid-GOP consumption. Explicit
  editorial cuts remain unchanged and native packet validation remains active.
- Expanded plans omit unreferenced candidate assets before worker resolution.
- Verification: full DataServer gate passes (vet, build, full tests: 322 s);
  shared contracts and affected worker suites pass, including real FFmpeg
  full-source certification, warm reuse and sparse-source refusal.

### Fixed — read both persisted window certificate representations

- Cache lookup and repeated registration accept both the first-registration
  metadata envelope and the direct certificate saved on deduplicated source
  rows, with identical identity/revision validation.
- The real-media registry regression now covers two windows mapping to the
  same bytes and reuses the second window through its source-specific proof.
- Verification: full assets suite and assets vet pass.

### Fixed — validate prepared-window evidence before reuse

- FINALIZE and the worker reuse endpoint require a complete certificate tied
  to the requested content-window identity, registered SHA/size and current
  preparation revision. An avcC hash alone no longer produces a cache hit.
- Single and batch repository lookups return the specific prepared-window
  source certificate. Byte-identical fragments shared by multiple windows
  cannot accidentally inherit another window's asset-level metadata.
- Verification: complete assets, worker-assets, pipeline and store suites pass;
  targeted certificate/identity regressions and affected-package vet pass.

### Fixed — preserve stock source digests through FINALIZE

- Stock snapshots, runtime binding indexes and preparation planning preserve
  `source_sha256`, using the same precedence as the shared stock contract.
  Known content no longer becomes a discovery request solely because the
  binding used the source digest field.
- Regression coverage pins snapshot preservation and planning without source
  identity discovery.

### Performance — avoid redundant assembly input work

- Validate each declared assembly binding once, including unattested files;
  repeated uses in the timeline do not trigger repeated SHA-256 scans.
- Cancel sibling asset resolutions after the first error and stop queued
  resolutions when their context is cancelled.

### Fixed — stock cursor and legacy assembly scheduling

- Stock selection and expansion prefer exact frame counts from matching
  certified canonical source assets; legacy metadata retains its duration fallback.
- Consecutive stock slots continue from the consumed source frame instead of
  repeating the beginning; a full pool cycle intentionally restarts sources.
- The persisted slice executor shares the copy executor's IO resource class
  and on-demand input contract; FINALIZE still fences incomplete plans.
- Updated architecture ownership to reflect worker preparation and direct mux.

### Removed — unused Master-side video materialization

- Removed the unreferenced Master source rewrite/trim implementation and its
  legacy packet-copy planning helpers. Worker preparation is the sole
  cold-window materializer; Master registration retains an independent media
  probe for worker-produced fragments.
- Removed the Master persisted keyframe probe index and its metrics. The Master
  registration probe does not have a stable source SHA/size key, so that index
  could not provide reusable source evidence. Worker certification remains
  content-addressed.
- Local full-module DataServer verification is required before this removal is
  pushed. Production timing measurements remain operator-led after deployment.

### Fixed — remote stock-window capability and fractional-frame validation

- Worker hello and heartbeats now advertise `stock_window_preparation` only
  when `video.prepare.window.v1` is actually registered, allowing the Master
  to gate stock final jobs on the capability the worker implements.
- Window validation compares integer-microsecond boundaries to rational frame
  rates with explicit timestamp quantization tolerance. Valid windows at
  fractional rates such as 24000/1001 no longer fail from floating-point
  round-trip error; wrong frame counts and off-frame boundaries still fail.

### Changed — fail closed instead of re-encoding existing video

- `video.prepare.window.v1` now packet-copies only. Source-window, avcC,
  profile, frame-boundary, or output-certification failures return
  `WINDOW_PACKET_COPY_INCOMPATIBLE`; there is no source normalization or
  encoded-window fallback. Prepared-window attestations require explicit
  `packet_copy_used` evidence, so older cache attestations are rejected.
- Packet-copy eligibility no longer applies the encoder's VBV max-rate to
  ffprobe's average bitrate. Short canonical clips (including single-frame
  windows) can exceed that average without being incompatible or requiring
  video encoding.
- Master stock-window preparation admits only canonical sources and
  keyframe-aligned intervals. It no longer normalizes an incompatible source
  or encodes a mid-GOP cut.
- Stock-pool selection is snapshotted and expanded by the Master into explicit
  source windows before dispatch. The Master certifies each selected window
  through packet-copy preparation; the worker rejects unresolved pool slots
  and no longer selects, probes, or prepares stock as part of assembly.
- The native mixed renderer, which normalized each video before packet mux,
  has been removed. Such plans fail with `video_reencode_forbidden`;
  copy-only assembly also refuses unsafe stock skipping.
- The canonical x264 projection now pins BT.709 primaries, transfer, and
  matrix coefficients in SPS VUI parameters as well as the FFmpeg container
  metadata. This restores the pinned `7201ce…` avcC identity on the local
  FFmpeg build; real producer, worker, and source-normalization probes pass.
- Verification: the full DataServer removal gate passes (`go vet ./...`,
  `go build ./...`, `go test -count=1 ./...`); the full worker Go suite passes;
  the native C++ engine builds and all 23 CTest cases pass. Shared contract
  tests pass. No remote computer or service was changed.

### Fixed — remove redundant prefetch wait from packet-copy assembly

- `video.assemble.copy.v1` now relies on the worker's content-addressed
  on-demand fetch instead of waiting for every assembly asset to be prefetched.
- The Master still blocks the claim while `runtime_assets_pending` is true, so
  PREPARE/FINALIZE ordering and the protection against `job_already_leased`
  remain intact. Slice assembly and unknown executors retain strict prefetch.
- Unlike the global `VELOX_PREFETCH_STRICT_CLAIM=false` workaround, this is
  scoped to the executor proven to support on-demand fetch.

### Changed — lower video preparation and assembly wait time

- Packet-copy fallback decisions now include structured eligibility and
  fallback reasons in the preparation certificate metadata, including source
  profile, bitrate, keyframe, certification and copy failures.
- Final-manifest artifacts resolve concurrently with a four-request bound;
  manifest state still commits atomically only after every artifact passes
  SHA-256 and size verification.
- Future prefetch can start while runtime assets are pending when a trusted
  locator and size are already available. This does not make the task
  executable: the existing FINALIZE/readiness gate remains authoritative.
- Fixed prepared-asset invalidation to delete by the task key used by the
  scheduler.
- Worker verification: `go test -race ./... -count=1` passed; focused
  `go vet` passed. Master verification: `go test -race
  ./internal/grpcserver/... -count=1` and focused `go vet` passed. Production
  end-to-end timing is pending deployment of the versioned worker image.

### Added — executor contracts and read-only job doctor

- The existing canonical `shared/taskcontract` package now also declares how
  an executor consumes a task: validation, authoritative required assets,
  prefetch eligibility and completion kind. Contracts consume a `TaskInput`
  view (executor ID, version and payload), so the persisted `TaskSpec` and
  its spec hash are unchanged. `video.prepare.window.v1` declares exactly
  its one source and does not require the job-wide prefetch plan;
  `video.assemble.copy.v1` and `video.assemble.slice.v1` declare the
  compiled-plan/runtime assets and keep the strict preparation gate.
  Unregistered executors remain conservative (legacy payload scan and
  prefetch required), so migration proceeds one executor at a time.
- DataServer placement now resolves `RequiredAssetKeys` from the contract, and
  the preparation gate uses `RequiresPrefetch` instead of an executor-ID
  special case. A window-preparation task no longer inherits the 246 sibling
  assets from the r67f job; assembly behavior is unchanged.
- New `velox-admin doctor --db PATH --job JOB_ID [--json] [--output PATH]
  [--stall-after DURATION]` opens SQLite read-only and reports
  ADVANCING/STALLED/BLOCKED/COMPLETE/UNKNOWN with stable cause codes
  (`PREPARATION_GATE_PENDING`, `RUNTIME_ASSETS_PENDING`,
  `RESERVATION_EXPIRED`, `WORKER_NOT_READY`, `CAPACITY_EXHAUSTED`,
  `FENCE_CONFLICT`, `ATTEMPT_SUCCEEDED_WITHOUT_COMMIT`, `NO_PROGRESS`,
  `NO_READY_TASKS`). Missing projections produce `INSUFFICIENT_EVIDENCE`
  instead of a guessed cause.
- Regression tests pin the single-source window declaration against the
  246-sibling-asset shape, assembly assets, conservative unknown executors and
  malformed payloads; doctor coverage pins pending preparation, expired
  reservations, fence conflicts, complete jobs and insufficient evidence.
- Verification: `go test ./taskcontract` in `shared`; the focused DataServer
  jobdoctor, velox-admin, artifacts, grpcserver and placement suites pass. The
  full-module gate (`scripts/ci/pre-removal-verify.sh`) is green: vet, build
  and `go test -count=1 ./...` (431 s), `OVERALL_RC=0`.

### Fixed — completion fixture classified in the SUCCEEDED-writer audit

- `internal/completion/dag_commit_test.go` seeds a `task_attempts` row with
  `SUCCEEDED` as a test fixture; it never flips `jobs.status`. The audit now
  allowlists it explicitly in the test-file list with the same documenting
  rationale as the other test fixtures.

### Fixed — reject video fragments without canonical H.264 identity

- A video asset is no longer treated as packet-copy-ready from profile, frame
  count, keyframe and GOP metadata alone. Compiled plans must also carry the
  certified `avcC`/SPS/PPS SHA-256 produced by the canonical worker encoder.
- Legacy Master-prepared fragments without that evidence become worker
  preparation cache misses. The worker prepares them against its encoder
  reference, and certified cache hits retain the same extradata identity.
- This prevents a late `media signature mismatch: extradata` failure during
  assembly after prefetch has already completed.

### Changed — progressive fMP4 admission evidence

- The fMP4 benchmark evidence schema is now version 2. The fail-closed gate
  requires at least 100 certified jobs, measured progressive overlap in at
  least 100 of them, positive bytes uploaded before render completion, a
  positive p95 overlap and a valid RFC3339 recording timestamp. A job count
  without evidence of actual render/upload overlap can no longer enable the
  profile.
- The chunk-manifest path reuses the resolver's verified SHA-256 and size and
  installs immutable payloads by hard link where possible, with atomic copy
  fallback. The roadmap now records this source implementation as complete;
  live multi-worker measurements remain an operational gate.
- Verification: `go test ./contract/...` in `shared`,
  `go test ./internal/chunkfactory ./internal/taskrunner/executors ./internal/worker ./internal/taskrunner`
  in `worker-agent-go`, and the focused DataServer pipeline/assets/store
  packages pass. The offline rollout (9 checks) and producer-job acceptance
  (5 checks) harnesses pass. A live 100-job benchmark remains unrun because it
  needs the production fleet and operator evidence.

### Changed — canonical H.264 identity and cache-first worker

- The shared canonical encoder projection now pins `-preset veryfast`,
  `-refs 1` and BT.709 `colorspace`/`color_primaries`/`color_trc`/
  `color_range` in addition to profile, level, GOP, B-frames and time base.
  These settings change the SPS/PPS a packet-copy muxer must share, so they
  are part of the stream identity rather than quality knobs.
- `CanonicalVideoEncoderArgsDigest` hashes the exact producer argument
  projection. Packet-copy preparation revision v2 instead binds the canonical
  profile, pinned `avcC`, and source acceptance rules; encoder quality changes
  no longer invalidate compatible packet-copy evidence.
- Worker `video.prepare.window.v1` certification builds a one-frame reference
  with the same canonical contract for its FFmpeg build, probes the reference
  `avcC` SHA-256 and rejects a fragment whose extradata differs
  (`WINDOW_EXTRADATA_IDENTITY_MISMATCH`). Warm-cache attestations apply the
  same comparison; a formally valid 64-hex hash is no longer sufficient.
- Worker dispatch is cache-first for prepared windows: before resolving or
  downloading the source it probes the worker-local fragment identity,
  immutable file metadata, profile and canonical `avcC`. A hit skips both
  asset resolvers, does not need the current FFmpeg binary, and executes
  without source bindings; an invalid local attestation falls back to normal
  resolution.
- Cache-hit segments now report `frames_encoded = 0` instead of attributing
  the output frame count to a window that did not run FFmpeg. The exact
  output frame count remains in the certificate's `output_frame_count`.
- Tests: a real-FFmpeg contract test compares the `avcC` of the Master
  normalization projection and `CanonicalVideoWindowArgs` on the same source;
  focused coverage pins extradata mismatch, warm-cache execution without
  source bindings, cache-first dispatch hit/miss and updated trimmer args.
- Verification: full `shared` and worker suites pass (`go vet ./...`,
  `go test ./...`); `staticcheck -checks U1000 ./...` reports zero findings on
  all three modules; `scripts/ci/pre-removal-verify.sh` is green
  (`OVERALL_RC=0`, vet 9 s, build 8 s, full DataServer tests 417 s);
  `git diff --check` is clean.

### Added — media-aware sparse MP4 source fetch (opt-in)

- New worker package `internal/mediarange` materializes only the MP4 byte
  ranges needed to decode one source window. It scans top-level boxes, parses
  the video track's `moov/trak/stbl` sample tables (`stts`, `ctts`, `stsc`,
  `stsz`, `stco`/`co64`, `stss`), resolves the window by composition time,
  applies a single-entry edit-list presentation offset, includes decoder
  pre-roll from the preceding sync sample and decodes through the next sync
  sample. The sparse file is written to a unique sibling and atomically renamed.
- `video.prepare.window.v1` uses it only when `VELOX_SPARSE_SOURCE_FETCH` is
  enabled. Unsupported containers (including fragmented MP4), servers that
  ignore Range, and any parse/transfer error fall back to the canonical full
  download, which still verifies the declared SHA-256 and size. Sparse
  bindings are marked `Sparse` so executors never emit a full-file hash for a
  file whose holes are not real source bytes.
- Tests: synthetic range/hole/fallback cases and a real FFmpeg fixture with
  B-frames whose sparse decode is compared against the full source with
  `framemd5`; parser coverage includes the media timescale (`mdhd`), `ctts`
  and an edit-list offset.

### Changed — prepared-fragment staging and warm-cache verification

- Prepared fragments are staged with a filesystem clone (FICLONE), then a hard
  link, then a streaming-copy fallback. The previous unconditional second copy
  into staging is gone; the staged bytes are hashed once and size drift is
  rejected.
- Warm worker-cache hits use a stat-based attestation (`dev/ino/size/mtime/`
  `ctime`) plus a 256 KiB head+tail sampled fingerprint for filesystems with
  coarse timestamps. A valid attestation skips the full-file SHA-256 scan and
  is invalidated on mutation.

### Fixed — exact window duration matches the declared frame count

- `exactWindowArgs` now appends the canonical `fps` filter after `setpts`. The
  MP4 muxer previously derived the stream duration from the last PTS, so a
  75-frame window reported 3.083333 s (74 frames' worth) instead of 3.125 s.
  `setpts` already spaces the frames on the canonical clock, so `fps` only
  stamps their durations; the output frame count is unchanged. The focused
  75-frame stock-window test and the full `internal/assets` suite are green.

### Fixed — canonical job retry transition aligned with the state machine

- `TestCanTransition` treated `FAILED → PENDING` as terminal, but the canonical
  registry explicitly registers that edge as the operator `JOB_MANUAL_RETRY`
  transition. The test and the `transitions.go` comment now match the intended
  state machine; the full-module gate is green.

### Removed — dead worker and intake code

- Removed the worker HTTP-trace/metrics subsystem (`recordAssetHTTPTrace`,
  `snapshotAssetHTTPMetrics`, `newAssetHTTPTrace`, `assetHTTPMetrics`) and the
  uncalled `CleanupAssetPartials` wrapper; only the shared `assetTransport`
  remains. `assetPath` mutators, `ClipLease.AssetKeys/Bindings`,
  `RecordNetworkBytes`, `Worker.acquireResumePublisher`,
  `Worker.canAcceptPhase`, `WaitForShutdown` and the
  `engine_metrics_projection` spawn/usage emitter had no callers and are gone.
- Removed the duplicate fMP4 gate test (the canonical fail-closed suite
  remains) and the obsolete `validateSubmitScenes` path. The live
  `ValidateSubmitJobRequest` supersedes it and rejects `scenes` outright as a
  legacy input, so the old validator could never run. The GPU sampler test now
  compares against `detectGPU()` instead of assuming a GPU-less host.
- Also removed 36 unreferenced unexported symbols across `shared`, `DataServer`
  and the worker agent: orphaned enqueue rewrite/normalization helpers,
  remote-engine DTO converters, unused placement/store/test helpers, unused
  jobperf phase-sorting code, publisher hash wrappers, and the GPU sampler
  wrapper/field. Entirely dead files deleted:
  `DataServer/internal/jobs/enqueue/normalize_metadata.go` and
  `DataServer/internal/remoteengine/{dto_assets,dto_metadata,dto_scenes}.go`.
- Removed the unreferenced 17 MB `codex-session-*.md` transcript from the
  repository root.
- Verification: `staticcheck -checks U1000 ./...` reports zero findings on all
  three Go modules; shared and worker full test suites are green;
  `scripts/ci/pre-removal-verify.sh` is green (vet, build and full DataServer
  tests, 552 s).

### Tests — fMP4 gate remains fail-closed

- Added `shared/contract/canonical_video_profile_fmp4_gate_test.go`: missing,
  empty, malformed, wrong-schema, under-sampled (<100 jobs), uncertified and
  undated evidence all keep the gate closed; 100/100 certified evidence still
  requires the separate `VELOX_FMP4_STREAM_PROFILE` opt-in. The profile stays
  disabled pending the production benchmark.
- Verification: `bash scripts/ci/pre-removal-verify.sh` is green — full-module
  `go vet ./...`, `go build ./...` and `go test -count=1 ./...` (552 s after
  the dead-code cleanup),
  including the real-FFmpeg asset suite and the sparse `framemd5` test.

### Changed — worker source identity discovery and Master fragment reuse

- FINALIZE no longer fails, and never downloads on the Master, when a Drive
  stock window has no certified source SHA. `PlanDriveStockWindowTasks` emits
  a deterministic `source_identity_discovery` request from the declared
  asset/Drive identity, size and window. The worker resolves only that source
  through the verified download path, binds the discovered SHA into its
  certificate, and publishes the resolved request; the Master validates the
  discovered identity and registers the fragment by content. A discovery
  request that also declares a SHA is rejected, and the contract refuses a
  discovery certificate without a discovered SHA.
- When worker preparation is wired, the FINALIZE fallback
  (`PrepareDriveStockWindows` on the Master) is disabled. A residual Drive
  stock plan with an empty preparation plan now fails closed instead of
  silently materializing bytes on the control plane.
- FINALIZE consults `LookupPreparedWindowAsset` before publishing preparation
  tasks. A READY fragment registered by another job or worker is reused
  directly; reused bindings are persisted in `runtime_prepare_window_reuse`
  and merged with worker certificates when the assembly plan is rewritten.
  This closes cross-worker reuse without re-encoding, re-probing or
  re-transferring the source.
- Tests: discovery contract/certificate binding, planner discovery without a
  download, FINALIZE reuse partitioning and persisted bindings, and a real
  FFmpeg 7 run of the prepared-window executor. Full-module verification is
  recorded in the roadmap.

## [1.4.52] - 2026-10-31

### Fixed — copy-only audio alignment with frame-rounded fragments

- Allow the copy-only packet mux's existing 50 ms duration tolerance in the
  initial timeline check, matching the later stream-duration validation.
  Independently rounded 24 fps fragment durations can otherwise exceed the
  audio timeline by a few microseconds and reject a valid render.
- Added coverage for a 10 μs audio/video duration difference while retaining
  the failure case for materially short audio.

## [Unreleased] - 2026-09-28

### Fixed — SQL ownership ratchet green again (Drive relay + delivery timing)

- `main` was red on `scripts/ci/ratchet-sql.sh`: the Drive stream relay
  (`drive_stream_relay.go`) carried 12 direct SQL statements outside the
  canonical store gateway, and `deliverystore/marks.go` had grown to 15
  violations against its baseline of 12.
- New store leaf `internal/store/deliveryrelay` now owns the entire
  `drive_relay_sessions` persistence (sessions CRUD, destination lookup,
  CAS in-flight claim, verify/abort, verified-evidence read) plus fixture
  tests on a real SQLite database; `drive_stream_relay.go` keeps only
  chunking/resumable-upload policy and holds **zero** SQL coupling.
- `MarkDeliverySucceededWithTiming` no longer writes `delivery_attempts`
  inline: the write moved to `SQLiteStore.SeedDeliveryProviderTiming`
  (store side) and is injected into the leaf through the new generic
  `ProviderTimingSeeder[T]` seam (`deliverystore` cannot import `store`
  because store package tests import the leaf). The seeder runs inside the
  SAME transaction as the `job_deliveries` CAS — timing evidence and the
  transition stay atomic — and fails closed when not wired. Byte-identical
  JSON result mutation.
- The SQL-ownership ratchet is green again: 60 → 59 files with violations
  (the new relay file never entered the baseline); no baseline entry was
  relaxed and no `--update` regeneration was used.
- Verification: `ratchet-sql.sh` OK, `check-architecture.sh` OK,
  `check-secrets.sh` OK, and the full AGENTS.md §1 gate
  (`scripts/ci/pre-removal-verify.sh`: vet/build/test full-module)
  green, including the new `deliveryrelay` tests.

### Changed — reject legacy scene authoring before Drive access

- CreatorPush already requires the producer-compiled V2 plan and rejects
  legacy `scenes` input. It no longer lists Drive folders from that rejected
  input before returning 422. Folder expansion remains available for the
  supported V2 `stock_pool` contract.
- Removed the unreachable accepted-payload warning path and its sunset metric;
  the old scene-kind contract is no longer an intake compatibility surface.
- `?dry_run=true` on both intake endpoints runs the exact parse +
  worker projection and returns the render summary (scene counts,
  clip/stock split, overlays, runtime assets/audio, final-mix vs
  timeline coverage) without creating forwardings, jobs, or tasks.
- `[RENDER_INPUT_DIAGNOSTIC]` placement lines now also report
  `kind_clip_without_clip=` and `clip_audio_omitted=` (clip sources
  dropped by design under a final narration mix).
- New ops helper `scripts/ops/diff-job-payloads.sh <job-a> <job-b>` for
  semantic TaskSpec diffs; scene contract documented in
  `docs/CREATOR-PUSH.md` ("Scene declaration contract").
- Verification: `go vet ./...` + `go build ./...` + `go test -count=1`
  on `shared/contract`, `DataServer/internal/{metrics,handlers/server/pipeline,grpcserver}`.

### Fixed — Drive project folders take the video title

- Drive relay project subfolders were created with the opaque artifact id
  (sha) while the MP4 inside already carried the human-readable video
  title. The relay now resolves the title (metadata `file_name`/`title`,
  then `video_name`, then `request_json` script title) before creating the
  folder, sanitized via `paths.SanitizeDriveFolderName`.
- The verified-artifact upload path passes the same title as the project
  folder name, so folder and MP4 share one online name. The artifact id
  stays as deterministic fallback when no title resolves.
- Relay reconciliation is unaffected: it matches files via Drive
  `appProperties` (`velox_artifact_id`/`velox_destination_id`/
  `velox_publication_id`), not folder names.
- Verification: `go vet ./...`, `go build ./...` full-module in
  `DataServer/`, plus `go test -count=1 ./internal/deliveries/...` and
  `go test -count=1 ./internal/integrations/drive/...`.

### Performance — overlap Drive delivery with artifact upload

- Added a master-side Drive resumable relay for durable progressive-upload
  chunks. The relay starts from the early artifact upload plan and sends
  ordered chunks to Drive while the worker is still rendering and uploading
  to the master; OAuth tokens and resumable session URLs stay on the master.
- Persist relay offsets and in-flight state in SQLite so interrupted PUTs can
  resume from Drive's committed byte range. Reconcile a completed Drive file
  by artifact, destination, and publication identity, then require the
  master's received SHA-256 and size to match before reusing it.
- Relay setup, transfer, expiry, or reconciliation errors leave the verified
  artifact delivery path available as fallback. Drive output retains the
  configured video title as its filename.
- Production baseline before relay: 34 successful deliveries in seven days,
  averaging 37.6 seconds for delivery and 335 MB per artifact; actual future
  savings depend on upload/render overlap and will be measured from reruns.
- Verification: `go test -count=1 ./...`, `go vet ./...`, and `go build ./...`
  passed in `DataServer/`.

### Performance follow-up — preparation and prefetch

- Reserve the selected warm worker synchronously at submission, before the
  wider plan refresh, so a claim tick cannot race ahead and assign the task to
  a different worker.
- Start a stock-asset plan for PENDING PREPARE tasks. FINALIZE refreshes the
  same reservation with the new task revision and runtime assets, allowing
  known stock downloads to overlap generated media.
- Persist worker-verified Drive asset identities in the Master catalog and
  reuse fresh SHA-256/size metadata for later plans. Catalog entries expire
  from reuse after 24 hours because Drive locators may be overwritten.
- Coalesce matching asset work items across jobs in the worker queue while
  retaining one resolver lease and PREPARED certificate per job. Reuse verified
  media metadata for content-identical assets; the wire plan still carries
  each job's asset manifest for lineage and claim verification.
- Fast assembly fails closed when any required asset is missing or
  unverifiable at execution. When the metric is nonzero, the worker resolves
  manifest assets through the canonical cache resolver, refuses the current
  attempt, and lets a fresh attempt pass the normal binding gate.
- Build verification: `go build ./...` in `DataServer/` and
  `RemoteCodex/native/worker-agent-go/`. Tests were not run.

### Fixed — stock clips stay packet-copy only

- Recover unsafe stock cut points with packet-copy handling; never send the
  rest of the timeline through a video encoder because one stock boundary is
  not copy-safe. Scope tail-gap recovery to stock plans and keep standard mux
  inputs lazily opened.
- When a stock interval cannot be copied safely, skip/replace that interval
  while preserving timeline duration and audio sync. Do not transcode it.
- Commits: `0de1ccb8`, `b492ca28`, `51e3fecc`, `15d9cf16`.

### Verified — full Milton job rerun on worker 51

- Re-submitted the original complete task payload, retaining its 177 base
  clips, 15 overlays and 101 runtime assets, including final audio and BGM
  references. The run completed as `job_07310e506f58e8c1` and was delivered
  to the requested Drive folder.
- The render produced 207 packet-copy segments: 100% packet copy, zero video
  transcode/encode passes, and zero decoded/composited frames. The output has
  H.264 video and stereo AAC audio. Render task time was 20.3 seconds; Drive
  delivery took about 59 seconds.

### Performance finding — asset preparation delays job start

- The run waited 3 minutes 35 seconds between job creation and task start.
  The first 209-entry prefetch plan went to `velox-worker-13197`; the task was
  later assigned to `velox-worker-523925eb`, which received a second plan.
- The assigned worker recorded 17 cache misses and about 86 MB of transfers.
  The earlier worker later failed to warm the BGM asset because its cache file
  was missing. This identifies worker reassignment and cache preparation as
  the current startup delay; packet-copy rendering itself took about 20
  seconds.
- Follow-up: bind prefetch to the selected worker, start stock-asset prefetch
  earlier while the 77 generates overlays/audio, and deduplicate the prefetch
  plan against unique required assets.

## [v1.4.2] - 2026-08-28

### Preparation gate test correction

- Preserve explicit legacy empty reservation state in test fixtures while
  retaining the strict `PREPARED` claim fence in production.

## [v1.4.1] - 2026-08-28

### Strict preparation claim fence

- Keep asset-bearing READY tasks out of `ClaimTaskForWorkerAtomic` until the
  worker has a matching reservation-scoped prepared certificate.
- Preserve the normal claim path for tasks without required assets.

## [v1.3.9] - 2026-08-28

### Strict preparation gate

- Add reservation-scoped prepared-asset lineage and an opt-in claim gate so
  strict workers do not create an Attempt before required assets are ready.
- Carry the task revision fence through worker prefetch lifecycle events.

## [v1.3.8] - 2026-08-28

### Release metadata

- Refresh canonical worker build metadata so the image version and checkout
  remain aligned during certification.

## [v1.3.7] - 2026-08-28

### Release verification

- Accept indented Buildx digest output when verifying the published worker
  image against the immutable digest emitted by the build.

## [v1.3.6] - 2026-08-28

### Prefetch certification and benchmark context

- Certify asset preparation, cache binding, prefetch origin, and durable
  worker telemetry for execution inspection.
- Pass worker context and benchmark identity through the render runner so
  scorecards measure the actual worker/cache/concurrency configuration.

## [v1.3.5] - 2026-08-27

### Observability timeline labels

- Use the canonical event name, action, or component fallback when rendering
  durable execution events in operator inspection.

## [v1.3.4] - 2026-08-27

### Observability timeline

- Expose the durable task execution timeline in `job inspect` and the job
  events endpoint alongside the legacy lifecycle journal.
- Preserve compatibility with stores that predate the execution-event table.

## [v1.3.3] - 2026-08-27

### Benchmark scorecard validation

- Persist worker benchmark results and scorecard validation data.
- Add the `benchmark-collect` fleetctl command for Matt Damon workload measurements.
- Keep the worker image release pinned to a new immutable digest for this checkout.

## [v1.3.2] - 2026-08-27

### Worker admission and progressive part tuning

- Publishing and commit-wait no longer consume render admission capacity;
  active publication remains bounded by the existing `PublisherPool`.
- Progressive upload part concurrency is configurable through
  `VELOX_PROGRESSIVE_PART_CONCURRENCY`, defaulting to 4 for compatibility and
  allowing controlled 4-vs-8 benchmarking.
- Progressive COMPLETE, artifact locking, resume and the fMP4 disabled gate
  are unchanged.

## [v1.3.0] - 2026-08-24

### Worker image v1.3.0 — warm assembly prefetch + delivery consolidation

Canonical worker image release built from the v1.2.43 codebase. Published
and deployed to all 4 fleet workers (`host_57_129_132_133`,
`host_57_131_20_173`, `velox-worker-13197`, `velox-worker-523925eb`) via
canary rollout. Image digest: `sha256:ca617b2ef22344cd64ebc428501217973f8cfc0b656108d7cea810f1e9aaa11a`.

**Features:**

- `92f874f1` — Complete warm assembly prefetch path: workers now pre-fetch
  and stage assembly inputs before job assignment, reducing cold-start
  latency for scenes with cached source assets.
- `4d1ba8e0` — Consolidate delivery runner and session handling: unified
  session lifecycle management reduces code duplication across delivery
  paths and simplifies error propagation.

**Fixes:**

- `79876991` — Preserve applied migration checksum: the schema migration
  verifier now correctly handles the applied-migration checksum across
  restarts, preventing spurious migration re-runs.
- `6e672fef` — Handle multiline master image tags: the fleet controller
  correctly parses Docker image tags that span multiple lines in the
  deployment configuration.

**Ops:**

- Canary rollout script and test harness pinned to v1.3.0 image digest.
- CI build pipeline (`worker-image.yml`) triggered and certified all steps
  (build, sign, verify, baseline, real-bootstrap) in 8m44s.

## [Unreleased] - 2026-08-27

### STEP D — asset_preparation drill-down on the wire (wall vs work)

The waterfall STEP A–C chain (canonical attempt milestones, durable reports,
`WaterfallBuilder` with `coverage_pct`/`unaccounted_ms`, execution-level
waterfall block for `fleetctl job inspect`) is closed by the drill-down INSIDE
the dominant bucket. Wire→ingest→read model, one atomic tranche:

- `proto/velox/control/worker_control.proto` — new `AssetPreparationBreakdown`
  message + `TaskResult.asset_preparation = 24`; descriptor regenerated via
  `scripts/gen-proto.sh` (`shared/controltransport/pb`).
- Worker — the resolver-sink accumulator already measured the per-attempt
  drill-down (cache lookup / remote wait / download wall-vs-work / hash verify /
  metadata probe / local materialize); it now rides the typed report field and
  `buildTaskResult` maps it 1:1 onto the pb message. An idle resolver attaches
  NO breakdown: absence stays honest, never zero-filled.
- Master — `raw_report_json` decode accepts protojson camelCase string-int64
  AND snake_case number spellings; the breakdown rides `AttemptWaterfall` and
  therefore the §20 execution `waterfall` block verbatim. Sub-phase sums may
  overlap (parallel downloads) and are deliberately never re-combined into a
  coverage number master-side.
- Pins — worker: `TestAssetPreparationSummary_AggregatesPerAttemptDrillDown`
  extends to the typed field; idle-tracker absence locked in
  `TestAttachAssetOperationsPreservesAbsentCacheFacts`. Master:
  `TestDecodeAttemptWaterfall_CarriesAssetPreparationDrillDown` locks the exact
  protojson wire shape end-to-end from raw report to read model.

Verification given the Windows host: cross-compiled linux/amd64 build+vet of
the touched worker packages and the regenerated pb, full `velox-shared`
telemetry vet/test, DataServer observability package green (`go vet` +
`go test -count=1`).


## Historical changelog archive

Entries dated **2026-07-27 and earlier** are preserved in the dedicated
[historical changelog archive](docs/history/CHANGELOG-2026-07-27-and-earlier.md).
The archive keeps the original headings, commit references, verification notes,
and chronological order.

More recent archived entries (kept with their original headings and
verification notes):

- [2026-08-16 to 2026-07-29](docs/history/CHANGELOG-2026-08-16-to-2026-07-29.md)
- [2026-07-28](docs/history/CHANGELOG-2026-07-28.md)
- [2026-07-25 and earlier](docs/history/CHANGELOG-2026-07-25.md)

## Historical anchors

The following compatibility anchors preserve direct links that used to
point into the parent document:

<a id="unreleased-2026-07-27"></a>
- [[Unreleased] - 2026-07-27](docs/history/CHANGELOG-2026-07-27-and-earlier.md#unreleased-2026-07-27)

<a id="validator-extensibility-data-driven-per-route-invariants"></a>
- [Validator extensibility — data-driven per-route invariants](docs/history/CHANGELOG-2026-07-27-and-earlier.md#validator-extensibility-data-driven-per-route-invariants)

<a id="payload-hash-idempotency-409-on-idempotencykeyreused"></a>
- [Payload-hash idempotency: 409 on `idempotency_key_reused`](docs/history/CHANGELOG-2026-07-27-and-earlier.md#payload-hash-idempotency-409-on-idempotencykeyreused)

<a id="v1221-2026-07-11"></a>
- [v1.2.21 (2026-07-11)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#v1221-2026-07-11)

<a id="behavior-changes"></a>
- [Behavior changes](docs/history/CHANGELOG-2026-07-27-and-earlier.md#behavior-changes)

<a id="unreleased-2026-07-17"></a>
- [[Unreleased] - 2026-07-17](docs/history/CHANGELOG-2026-07-27-and-earlier.md#unreleased-2026-07-17)

<a id="youtubesocial-cleanup-finale"></a>
- [YouTube→Social: cleanup finale](docs/history/CHANGELOG-2026-07-27-and-earlier.md#youtubesocial-cleanup-finale)

<a id="submodule-relationship"></a>
- [Submodule relationship](docs/history/CHANGELOG-2026-07-27-and-earlier.md#submodule-relationship)

<a id="pr-157-size-benchmark-regression-net-artefacts"></a>
- [PR-15.7 — Size-benchmark regression-net artefacts](docs/history/CHANGELOG-2026-07-27-and-earlier.md#pr-157-size-benchmark-regression-net-artefacts)

<a id="pr-158-youtube-social-api-separation-final"></a>
- [PR-15.8 — YouTube → Social API separation (final)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#pr-158-youtube-social-api-separation-final)

<a id="pr-159-youtube-social-api-migration-closure-conclusive-record"></a>
- [PR-15.9 — YouTube → Social API migration closure (conclusive record)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#pr-159-youtube-social-api-migration-closure-conclusive-record)

<a id="removed"></a>
- [Removed](docs/history/CHANGELOG-2026-07-27-and-earlier.md#removed)

<a id="added"></a>
- [Added](docs/history/CHANGELOG-2026-07-27-and-earlier.md#added)

<a id="changed"></a>
- [Changed](docs/history/CHANGELOG-2026-07-27-and-earlier.md#changed)

<a id="commit-chain-10-commits-chronological"></a>
- [Commit chain (10 commits, chronological)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#commit-chain-10-commits-chronological)

<a id="verification"></a>
- [Verification](docs/history/CHANGELOG-2026-07-27-and-earlier.md#verification)

<a id="refs"></a>
- [Refs](docs/history/CHANGELOG-2026-07-27-and-earlier.md#refs)

<a id="pr-1510-socialgateway-legacy-alias-honor-cycle-retired"></a>
- [PR-15.10 — `SOCIAL_GATEWAY_*` legacy alias honor-cycle retired](docs/history/CHANGELOG-2026-07-27-and-earlier.md#pr-1510-socialgateway-legacy-alias-honor-cycle-retired)

<a id="pr-1516-no-youtube-regression-ci-guard-workflow"></a>
- [PR-15.16 — no-youtube-regression CI guard workflow](docs/history/CHANGELOG-2026-07-27-and-earlier-part2.md#pr-1516-no-youtube-regression-ci-guard-workflow)

<a id="pr-1514-residuo-4-closure-externaldestinationid-canonical-rename"></a>
- [PR-15.14 — Residuo 4 closure: ExternalDestinationID canonical rename](docs/history/CHANGELOG-2026-07-27-and-earlier-part2.md#pr-1514-residuo-4-closure-externaldestinationid-canonical-rename)

<a id="pr-1513-residuo-3-closure-opaque-mode-wire-contract"></a>
- [PR-15.13 — Residuo 3 closure: opaque-mode wire contract](docs/history/CHANGELOG-2026-07-27-and-earlier-part2.md#pr-1513-residuo-3-closure-opaque-mode-wire-contract)

<a id="pr-1512-residuo-2-closure-opaque-mode-destination-model"></a>
- [PR-15.12 — Residuo 2 closure: opaque-mode Destination model](docs/history/CHANGELOG-2026-07-27-and-earlier-part2.md#pr-1512-residuo-2-closure-opaque-mode-destination-model)

<a id="pr-1511-operator-facing-youtube-residue-audit-script"></a>
- [PR-15.11 — Operator-facing YouTube-residue audit script](docs/history/CHANGELOG-2026-07-27-and-earlier-part2.md#pr-1511-operator-facing-youtube-residue-audit-script)

<a id="post-refactor-state-structural-refactor-series-follow-on-features"></a>
- [Post-Refactor State (structural refactor series + follow-on features)](docs/history/CHANGELOG-post-refactor-state.md#post-refactor-state-structural-refactor-series-follow-on-features)

<a id="commit-chain-chronological-oldest-first"></a>
- [Commit chain (chronological, oldest first)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#commit-chain-chronological-oldest-first)

<a id="per-split-breakdown-original-split-files"></a>
- [Per-split breakdown (original → split files)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#per-split-breakdown-original-split-files)

<a id="cumulative-loc-impact-refactor-series-only-git-show-shortstat"></a>
- [Cumulative LOC impact (refactor series only, `git show --shortstat`)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#cumulative-loc-impact-refactor-series-only-git-show-shortstat)

<a id="validation-evidence-post-refactor-all-green-on-main"></a>
- [Validation evidence (post-refactor, all green on `main`)](docs/history/CHANGELOG-2026-07-27-and-earlier.md#validation-evidence-post-refactor-all-green-on-main)

<a id="zero-regression-check-vs-baseline-0d42b46"></a>
- [Zero-regression check vs baseline `0d42b46`](docs/history/CHANGELOG-2026-07-27-and-earlier.md#zero-regression-check-vs-baseline-0d42b46)

<a id="follow-on-features-enabled-by-the-structural-cleanup"></a>
- [Follow-on features enabled by the structural cleanup](docs/history/CHANGELOG-2026-07-27-and-earlier.md#follow-on-features-enabled-by-the-structural-cleanup)

<a id="files-intentionally-not-split"></a>
- [Files intentionally **not** split](docs/history/CHANGELOG-2026-07-27-and-earlier.md#files-intentionally-not-split)
## [v1.4.0] - 2026-08-28

### Asset origin certification

- Record resolution timestamps and enforce temporal proof for prefetch-origin
  classification.
- Add worker tests covering identity, timing, and byte-level attribution.

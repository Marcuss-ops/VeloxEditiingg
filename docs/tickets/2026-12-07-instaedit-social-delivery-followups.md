# InstaEdit social delivery reconciliation follow-ups

Date: 2026-12-07  
Scope: Velox Master ↔ InstaEdit Social delivery status, metadata enrichment, and
operator visibility. The rendering worker 57 is out of scope.

## Verified baseline

- The Master discovery and direct-publish APIs were exercised against the
  connected YouTube workspace. Discovery returned 59 channels, 56 of which
  were publishable.
- A five-second, full-black H.264 MP4 was accepted for all 56 publishable
  channels with `privacy_status: "private"`.
- A live per-channel audit found all 56 videos present, private, processed, and
  reporting copyright clear. The audit is recorded locally at
  `/tmp/velox-test-video-final-audit.json`.
- This verifies upload and YouTube state. It does not certify that every
  internal delivery ledger row reached a terminal success state.

## Implementation progress — 2026-12-07

The following code changes are now present on `main`:

- InstaEdit `36f24acf`: save the YouTube media checkpoint with the external
  delivery and resume publication from that checkpoint; do not send an
  already-uploaded delivery back through artifact download.
- InstaEdit `e9162f4b`: retry only the saved-video publication phase. The retry
  endpoint refuses a delivery without a persisted platform media ID.
- InstaEdit `c9e058e0`: persist effective YouTube privacy only after read-back,
  separately from requested privacy.
- InstaEdit `48d390c6`: park expired upload leases as
  `upload_result_unknown` with `UPLOAD_RESULT_UNKNOWN`. They are not eligible
  for automatic upload retry until the remote outcome is reconciled. The
  content-pipeline response exposes the state and error code.
- InstaEdit `ad7b44e5`: skip a redundant privacy update only when a live
  YouTube read-back matches privacy and all non-empty requested metadata, and
  no publish schedule needs applying.
- InstaEdit `c7c4d599`: persist empty copyright-region lists. The scheduled
  worker-to-Master-to-UI cycle remains to be certified.
- InstaEdit `748f87d3`: report copyright as `unknown` when YouTube omits
  processing evidence; only report `clear` after `processingStatus=succeeded`.
  Unknown results remain eligible for a later check, with migration 139
  updating the pending-check index.
- InstaEdit `1174954c`: add a workspace-scoped calendar read API that returns
  scheduled package metadata, channel targets, delivery state, video ID,
  requested/effective privacy, retry timing, and errors. Add an owner-scoped
  recovery endpoint for `upload_result_unknown`; it reads the supplied video
  from YouTube, checks channel ownership and private visibility, and atomically
  binds the ID without initiating another upload. The state-machine edge is
  operator-only and duplicate video-ID bindings are rejected.
- InstaEdit `0da14d47`: cap publish-target retries at eight attempts, close
  both the target and external delivery as dead-letter while preserving the
  private video ID/URL, honor NVIDIA translation `Retry-After` on HTTP 429,
  and fail closed for empty/identical output or an unconfigured translator.
  The calendar projection now includes the derived YouTube watch URL.
- InstaEdit `a6cbe942`: the workspace-bound private-video inspection API now
  returns the live copyright result with `copyright_source=youtube_live` and
  `copyright_checked_at`; the Master channel-video proxy preserves both.
- InstaEdit `8c1e5e30`: exercise the `videos.update` payload for `unlisted` and
  `public`, and safely capture representative YouTube HTTP 400 machine reasons
  without returning provider messages.
- InstaEdit `8a0a94ec`: cover the copyright worker's scheduled initial cycle
  through the repository handoff, including verified-clear evidence and
  non-nil empty region lists. The repository test pins PostgreSQL empty-array
  binding; a real database cycle is still open.
- InstaEdit `2eb59e63`: persist live YouTube privacy evidence from the
  scheduled copyright checker and reconcile an already-uploaded external
  delivery from the verified video ID, privacy, processing, and copyright
  result. This does not initiate another upload.
- InstaEdit `0aa8a384`: include `post_targets.attempt_count` in the pending
  target query and scan it into the worker model. Before this fix the worker
  always saw zero, so its configured eight-attempt retry budget did not stop
  repeated translation failures.
- InstaEdit `d5487961`, `7afbd75b`, `fde769f2`, `bec33bf2`, and `3a3f743f`:
  allow an explicit retry of a dead-lettered publish only when the matching
  YouTube video ID is still checkpointed; resolve its exact post target from
  `upload_job_id`, reset only the publish retry budget, and keep the worker
  transition map terminal. The operator-only `dead_letter → retry_wait` edge
  is modeled separately. A database enum constraint is respected (`dlq`, not
  the legacy `dead_letter` target value).
- Velox Master `693dfc98`: intermediate InstaEdit delivery states project as
  `processing`; the API also returns the saved media ID and URL.
- Velox Master `b3f04124`, `fd4a4732`, `a1a2e1b0`, and `b2348581`: persist direct
  publication operations, expose live delivery reconciliation and verified
  privacy, and refresh InstaEdit state before retrying. A retry requires a
  current failed/retry-wait state plus a saved remote media ID.
- Velox Master `d0ce8219`: validate batch response count and delivery ID
  correlation before associating results with requested destinations.

PipelineGen is inactive and explicitly outside this work. The deployed state
and production evidence collected on 2026-12-07 are recorded below.

## Production verification — 2026-12-07

- Master 51 runs Velox server v1.4.56, commit `71e2936b`, pinned to
  `ghcr.io/marcuss-ops/velox-server@sha256:e4cbe03e447ec3c78600ea00cd9cb0690d07b06eefc8f61440c5230e8b5961c9`.
  The signed image was verified against the `master-image.yml` workflow and
  deployed with the canonical production script. `/health` reported healthy
  and `/health/ready` reported ready.
- The live Master SQLite database has zero `direct_social_publications` rows.
  The 56-video InstaEdit audit therefore has no matching Master direct-publish
  operation to correlate with its per-channel delivery projection. The Master
  routes and persistence are covered by repository tests, but live
  Master-to-InstaEdit direct-publish tracking remains unverified.
- InstaEdit commit `0aa8a384` passed `integration-fast` run `47813679005`,
  including all three Go race shards, static checks, worker tests, and database
  integration lanes. The canonical backend deploy completed on Master 51;
  public `/ready` and `/api/v1/health` returned 200.
- InstaEdit commit `863e2d59` passed `integration-fast` run `47815943121`,
  including all three race shards, static checks, worker tests, frontend checks,
  and database integration lanes. The canonical deploy completed on Master 51;
  `/ready` and `/api/v1/health` returned 200. At worker startup, the publisher
  reclaimed the two expired leases whose YouTube video IDs were already
  persisted. Expired YouTube leases without a saved video ID are now excluded
  from automatic requeue.
- A read-only aggregate query against the live InstaEdit database found all 56
  test rows with a saved YouTube video ID, 56 distinct IDs, 56 effective
  `private` read-backs, and 56 recent copyright checks with
  `copyright_status=clear`, `copyright_processing_status=succeeded`, and no
  blocked regions.
- After the lease-recovery deploy, one read-only aggregate query confirmed the
  56 delivery rows agree across `external_deliveries` and `post_targets`: 37
  `published`, 19 `dead_letter`/`dlq`, zero `retry_wait`, and zero `publishing`.
  All 56 still have distinct saved video IDs, effective `private` read-backs,
  and recent successful copyright checks. No second upload was performed.
- A controlled operator retry of one rate-limited dead-letter target completed
  as `published`. The YouTube ID before and after the retry was identical, so
  the worker resumed from the saved video and did not upload a duplicate. A
  second rate-limited retry exhausted its bounded budget and returned to
  `dead_letter`, also preserving the same video ID.
- At the 2026-12-07 13:04 UTC snapshot, all 57 private test videos had distinct
  saved YouTube IDs and persisted `clear`/`succeeded` copyright evidence with
  empty blocked-region lists. The latest `checked_at` was 12:24 UTC. Delivery
  state converged to 39 `published` and 18 `dead_letter`; there were zero
  `retry_wait`/`retrying` targets. The 18 terminal errors were 12 identical
  translation outputs, four YouTube `invalidTitle` responses, and two
  translation rate limits.
  Retry pickup respects the stored counter and expired-lease recovery never
  re-uploads a video whose ID is already saved.
- The Master-facing per-channel projection of these live states and live
  `private → unlisted` / `private → public` transitions remain unverified.
- After the above audit, a live Master direct-publish smoke selected one of
  the 56 publishable destinations from the 59-channel catalog. The request was
  accepted and persisted as one Master publication with one correlated
  InstaEdit delivery. The Master publication and delivery read APIs converged
  to `published`, with a saved YouTube media ID and effective privacy
  `private`. This verifies the direct-publish tracking path for one destination;
  it does not certify the render-job path or public/unlisted transitions. The
  smoke created one additional private test video, beyond the original 56.
- The 19 original dead-letter deliveries were inspected by safe error code:
  15 failed during translation/enrichment and four received YouTube
  `invalidTitle` responses. All retain their uploaded video IDs and remain
  private. The title rejection cause is not yet established. These failures
  are terminal and bounded, but are not successful publications.
- No UI, PipelineGen, or rendering worker 57 changes were made.

## Remaining issues

### P1 — Reconcile internal delivery state with the actual YouTube result

At the end of the run, 20 of the 56 `post_targets` remained `retrying`, even
though the corresponding videos were already present and private on YouTube.
The provider-side delivery rows also remained in `downloading`; the delivery
read API normalized these to `waiting_thumbnail`. This makes job status
misrepresent the result and risks repeating work against a video that already
exists.

- [x] Trace state transitions from YouTube upload completion through
  `external_deliveries`, `post_targets`, callback/reconciliation, and the
  Master delivery projection. Intermediate states now remain processing;
  saved IDs and privacy evidence are projected.
- [x] Never repeat an upload when the media ID was saved: retry resumes the
  publish phase from that checkpoint.
- [x] Park an expired upload lease with no saved ID instead of automatically
  uploading again. The row now requires remote reconciliation.
- [x] Add an operator-safe reconciliation action for
  `upload_result_unknown`; it must verify the media belongs to the intended
  channel before attaching its ID. The endpoint only binds the verified
  private video and never authorizes or starts another upload.
- [x] Make terminal API status, internal ledger status, and platform evidence
  converge idempotently for the 20 previously observed deliveries; preserve
  the real `platform_media_id` and URL. The live snapshot now has zero active
  retries; all 57 test videos retain distinct platform IDs and verified
  private privacy evidence, with matching `published` or `dead_letter` ledger
  states.
- [x] Add regression coverage for upload-success followed by privacy-update
  failure; the retry preserves the saved YouTube video and skips a second
  upload. The Master callback journal also deduplicates replayed event IDs and
  ignores older per-delivery sequence numbers.
- [ ] Confirm the per-channel Master job status reports the reconciled result
  without relying on a separate live video-list lookup.

Observed failure groups in the 20 retrying targets:

- 15 translation/enrichment requests failed or returned unusable output
  (identical-to-source, empty output, or HTTP 429 rate limiting).
- 5 YouTube privacy updates returned HTTP 400 after video upload.

### P1 — Make translation/enrichment failures non-destructive

Metadata translation is ancillary to successful video upload. Empty output,
unchanged output, retired model IDs, provider errors, or rate limits must not
leave an already uploaded video in an endless retry state.

- [ ] Validate configured translation model IDs at startup or through a
  provider health check; surface a clear configuration error for retired
  models.
- [x] Bound retries for HTTP 429 using `Retry-After`; unchanged, empty, or
  provider failures cannot retry indefinitely (the target reaches dead-letter
  after eight attempts, while the video stays private).
- [x] Choose the fail-closed policy: do not fall back to source-language
  metadata when channel translation is enabled. Keep the uploaded video
  private and expose the translation failure through the delivery error.
- [x] Add unit coverage for empty, identical, rate-limited, unconfigured, and
  unavailable-model responses.

### P1 — Diagnose YouTube privacy update HTTP 400

Five targets uploaded successfully but their later YouTube privacy update
returned HTTP 400. The live video audit showed the tested videos as private,
but the delivery path must explain the provider rejection and verify the
effective privacy before declaring success.

- [x] Capture the safe YouTube machine reason and `videos.update` phase in the
  delivery error; provider messages and OAuth/request secrets are discarded.
- [x] Audit the local request shape: privacy-only updates send `part=status`;
  metadata updates send `part=snippet,status` with a valid category ID; the
  Phase-2 path uses the saved video ID. Focused API tests cover these shapes.
  This does not identify the provider-side reason for the five observed 400s.
- [x] Read back the effective privacy after update, and record success only
  when it matches the requested value.
- [x] Skip redundant updates only after read-back confirms the requested
  privacy and metadata, with no pending schedule change.
- [x] Add local tests for representative provider HTTP 400 reasons and the
  `unlisted`/`public` request payloads.
- [ ] Verify `private → unlisted` and `private → public` against authorized
  YouTube test channels; local request tests are not live transition evidence.

### P2 — Keep copyright evidence durable and visible

The live videos endpoint reported `copyright: clear` for all 56 test videos.
The InstaEdit persistence fix for empty copyright-region lists is committed.
The earlier follow-up had not observed the scheduled checker persistence
cycle; the production verification below now confirms recent persisted checks
for all 56 videos.

- [x] Add test coverage for the scheduled worker cycle and repository's empty
  PostgreSQL array binding (`checked_at` is set by the repository update).
- [x] Verify the scheduled checker result in the live database: all 56 rows
  have a recent `checked_at`, `clear` + `succeeded` evidence, and no blocked
  regions. The query also confirmed 56 persisted video IDs and live private
  privacy evidence.
- [x] Confirm the Master video-inspection response exposes the current
  copyright status and check timestamp per video, with workspace ownership
  enforced. The InstaEdit response and Master proxy are covered by focused API
  tests; the live database also confirmed persisted scheduled checks.
- [x] Keep unknown/not-yet-checked distinct from clear; `clear` requires
  successful processing evidence, and unknown results are rechecked.

### P2 — Expose actionable per-destination progress

- [x] Expose scheduled content package metadata, schedule, channel targets,
  delivery state, video ID, effective privacy, retry timing, attempt count,
  and safe delivery error fields through `GET
  /api/v1/content-packages/calendar` in InstaEdit `1174954c`.
- [x] Include the derived YouTube watch URL in the calendar projection.
- [x] Confirm the Master exposes channel and video status using the dedicated
  `social.channels.read` scope. The live API test returned 59 YouTube channels,
  56 publishable, and six videos for a sampled channel with a read-only key.
- [x] Keep upload percentage out of this API: the delivery contract does not
  provide a measured transfer-progress value, so reporting one would be
  misleading.
- [x] Enforce workspace isolation on the calendar API and account ownership on
  upload reconciliation. Runtime OAuth reconnection behavior remains to be
  verified against authorized test channels.

No UI work is in scope. The operator reads and manages this lifecycle through
the existing API/CLI surfaces.

## Acceptance criteria

- All 56 test deliveries converge to a truthful terminal state that agrees
  with the YouTube video ID, requested private visibility, and copyright
  evidence.
- Retrying or replaying a delivery does not create duplicate videos.
- Translation/provider failures cannot strand a successfully uploaded video
  in an unbounded retry loop.
- Delivery and video-inspection APIs expose per-channel status and copyright
  data without exposing OAuth credentials.
- A two-channel end-to-end rerun verifies independent retries and idempotent
  reconciliation. The broader 56-channel sweep remains an explicit operator
  test because it exercises the shared social provider rate limits.

## Explicitly out of scope

- No changes to the Velox Rendering Worker 57 or its rendering payload.
- No changes to PipelineGen; that branch is inactive and not part of this
  delivery path.
- No social OAuth credentials or channel names are sent to the rendering
  worker.

## Production follow-up — 2026-12-07 13:44 UTC

- InstaEdit `8486efce` fixes a second state mismatch found during a live,
  read-only audit: eight completed Google Drive exports had a completed Drive
  session and published post target, but their Velox `external_deliveries`
  rows were still `downloading` and the target rows had no remote file ID.
- The worker now persists the Drive remote file ID/URL to the delivery journal
  before completing the target. Migration 140 backfills only rows whose
  upload job, post target, Drive session, and remote ID already agree; it does
  not retry or start an upload. The SQL was dry-run in a transaction first and
  matched exactly those eight rows.
- Commit `8486efce` passed `integration-fast` after rerunning the one DB lane
  that initially failed while downloading a Go dependency, and passed
  `integration-slow` and `main-baseline`. The canonical backend deploy on
  Master 51 completed; `/ready` and `/api/v1/health` returned healthy.
- Post-deploy database verification: `google-drive/published=8`,
  `youtube/published=39`, `youtube/dead_letter=18`; all eight Drive delivery
  IDs match their completed session IDs and published target IDs. No upload
  was repeated. YouTube’s 18 dead-lettered videos remain private with their
  existing IDs and explicit metadata/translation errors.
- The earlier 56-video YouTube sweep and the separate Master smoke remain
  historical test evidence. The 18 terminal metadata failures, live
  `private → unlisted/public` transition certification, and end-to-end
  render-job path are still open; this deploy does not claim those tests.

## Master read-scope release — 2026-12-07 14:17 UTC

- Velox Master `5d2c6a48` gives channel catalog, channel-video, publication,
  and publication-delivery GET routes the workspace-bound
  `social.channels.read` scope. Publish and retry remain `jobs.submit` routes;
  a read key cannot submit or retry. A route integration test proves all four
  GET routes accept a read-only key and retain workspace scoping.
- The release version is `v1.4.58` (commit `c8f2fb6f`); the generated
  `RemoteCodex/BUILD_INFO.json` matches `VERSION.txt`. All four Master race
  shards passed. The signed digest passed the Master-only release verification
  workflow, then the canonical local deploy to Master 51.
- Master 51 now reports version `1.4.58`, commit
  `c8f2fb6f539b15281965fb3b8481f11dd29db5a4`, digest
  `ghcr.io/marcuss-ops/velox-server@sha256:1314e09f4153240149ac015518bfea77c71b30b891bdba866d5f7619b4c3aa58`,
  `/health=healthy`, and `/health/ready=ready` (11 checks). A live key with only
  `social.channels.read` returned the full catalog and channel video listing;
  the temporary key was revoked and verified inactive.
- The superseded Master `v1.4.57` artifact was not deployed. The version-triggered
  worker image workflow for that interim commit completed, but its artifact was
  not applied; the worker release workflow for `v1.4.58` was cancelled. Worker
  57 remains on its existing runtime image. PipelineGen and UI remain out of
  scope.

## Direct MP4 channel sweep — 2026-12-08

- Master 51 was healthy on Velox server `1.4.61`, commit `8f00a9cb`. The live
  YouTube catalog returned 59 channels: 56 had `can_publish=true` and
  `upload_video=true`; three had `reauth_required`, no upload capability, and
  no destination ID (`Crime Today Ind`, `PopPrime IND`, `PopPrime Tr`).
- A five-second, 1280x720 H.264 full-black MP4 was sent through
  `POST /api/v1/social/publish` to all 56 uploadable channels in one batch,
  with `privacy_status=private`. Master accepted 56/56 (publication
  `pub_c80c0ab472ebf9a1edda060b161ab865`, 5000 ms). No render job was created.
- The per-channel Master video API confirmed all 56 videos present and
  private. All 56 reported `copyright_status=clear`,
  `copyright_processing_status=succeeded`, and
  `copyright_source=youtube_live`; three titles were localized, so the audit
  matched their latest video IDs rather than title text. Every delivery had a
  saved YouTube media ID and effective private privacy.
- InstaEdit's per-delivery read returned 42 `published` and 14 `failed` with
  `PUBLISH_RETRIES_EXHAUSTED`. All 14 failed rows retained their uploaded
  video ID and private privacy. Their error messages consistently reported an
  NVIDIA translation response identical to the English source title for an
  English channel. The videos themselves were not missing or public; the
  failure is in the later per-channel metadata publication state.
- Root cause: Velox delivery metadata already accepts `language`, but the
  publish worker only read `source_language`. With no source language, it
  attempted to translate English titles to English and treated an identical
  result as failure. InstaEdit `b1bb8717` now falls back to the validated
  `language` alias; the regression test proves same-language channels skip the
  translator. The direct-publish example now includes `language=en` in Velox
  Master `3f371618`.
- InstaEdit `integration-fast` run `48035890955` passed on `b1bb8717`.
  The backend fix was deployed locally on the production VPS with the canonical
  `.env.dev` Compose command at 10:09 UTC. `api.instaedit.org` health and
  readiness returned OK; database and migrations were healthy, API logged no
  errors in the first ten minutes, and the worker was up.
- After deploy, the Master publication-deliveries read-back also converged to
  `published=42`, `failed=14`, with 56/56 saved remote IDs and effective
  privacy `private`; this matches the direct InstaEdit status audit.
- The 14 historical deliveries remain terminal `failed` because their saved
  post metadata has no source language; the new worker behavior does not alter
  already persisted requests. Their existing videos remain private and clear.
  Do not repeat the 56-channel upload. If clearing those historical ledger
  errors is required, add an audited metadata-correction/retry operation that
  resumes the saved video IDs without uploading duplicates.
- Temporary M2M keys used for the sweep and read-back were revoked. No OAuth
  credentials were read or exposed.

# Master/worker delivery and speed acceptance — TODO

Scope: `VeloxEditiingg` on `main`, including its `DataServer` module, shared
contracts, and tracked worker agent under `RemoteCodex/native/worker-agent-go`.
PipelineGen is out of scope and its separate local copies were removed from the
workspace. Checkmarks below mean local repository evidence is complete; live
production evidence is tracked separately.

## Job latency follow-up — 2026-12-04

- [x] Correct the runtime-history interpretation. `worker_task_runtime` is a
  live projection deleted after TaskResult commit; completed timing/cache data
  is durably stored in `task_attempt_reports`, `task_attempt_metrics`, and
  `task_phase_timings`. The canonical attempt table is `task_attempts` (there
  is no `job_attempts` row for these worker attempts).
- [x] Expose a bounded, owner-scoped summary of the durable report in
  `GET /api/v1/jobs/{id}`: worker wall time, waterfall phase timings and asset
  preparation/cache counts, bytes, wall/work time and verification time.
  The raw report and local paths are never returned by this projection.
- [x] Reclassify the apparent artifact-ready → delivery-queue gap. For
  `job_bcdb870f64432aa9`, worker wall time is 120.55 s (asset resolve 95.84 s,
  render 4.72 s, worker→Master artifact upload 19.99 s), followed by 38.2 s
  Master→Drive delivery; total job time is 160 s. For
  `job_26a0fcd00e6d5543`, worker wall time is 32.38 s (asset resolve 19.37 s,
  render 3.07 s, upload 9.94 s), followed by 20.4 s Drive delivery; total is
  54 s. The DB artifact row is created before worker upload completes, while
  the delivery row is queued at report commit, so the prior 12 s median was
  active publish work rather than idle delivery-runner wait.
- [x] Assess repeated prefetch snapshots. The first is submitted before lease
  to warm the reservation; the second refreshes the authoritative plan after
  claim. The worker reconciler recognizes the same scheduled task and does
  not enqueue duplicate downloads. Keep both versioned snapshots because
  reservation/plan-version fencing depends on refresh; repeated
  `prefetch_queued` rows count plan refreshes, not duplicate byte transfers.
- [x] Read complete cache evidence from the durable report: the 873 MB job
  had 0/64 cache hits; the 448.5 MB job had 30/64 hits (269.5 MB reused); the
  452.9 MB job had 35/72 hits (272.4 MB reused). The existing reports already
  contain this evidence; the polling projection now makes it directly
  available to owner clients.
- [x] Build the DataServer module (`go build ./...`) and validate the OpenAPI
  contract (`python3 scripts/api/validate_openapi.py DataServer/api/openapi.yaml`);
  both pass. No tests were run in this diagnostic implementation pass.
- [x] Add an explicit `deploy-production.sh --local --apply` path for operators
  already on the configured Master. It verifies the configured Master address
  resolves locally, preserves the existing fail-closed extra-key check, uses
  the same OpenBao resolver/validator, and applies the environment/restart
  without opening an SSH connection to the same host.
- [x] Commit and push the telemetry projection directly on `main`:
  `26007bbd` (`feat(api): expose durable worker timing and cache summary`).
- [x] Release and deploy the Master image containing the durable worker timing
  projection. Workflow `47317307434` passed all four race shards, build, push,
  and keyless signing; Cosign verified
  `ghcr.io/marcuss-ops/velox-server@sha256:d25008d6b5f452a1564788449539d912a8df7c1bd900af819be112c6448c4752`.
  Applied locally on Master 51 with the canonical OpenBao resolver and
  `deploy-production.sh --local --apply` (no SSH). `/health` is healthy at
  commit `26007bbd0336771c70c7764d8e1f20d91c2fd242`; the running container is
  pinned to the verified digest. The local apply permission check was fixed in
  `34b7618a` to inspect root-owned env files through sudo.
- [ ] Confirm an owner-scoped `GET /api/v1/jobs/{id}` returns
  `worker_timing.waterfall` and `worker_timing.asset_preparation` with the
  owning Producer M2M credential. That credential is not installed on Master
  51; the deployed handler stays M2M owner-scoped, so do not substitute the
  admin token or weaken the ownership check.

## Code and contract

- [x] Trace PREPARE `delivery_plan` through validation, atomic job/task creation,
  durable `job_delivery_plans`, FINALIZE, delivery execution, and GET receipt
  projection. Evidence: `atomic_job_task.go`, finalization delivery tests,
  `drive_delivery_receipt_test.go`, and full-module tests.
- [x] Implement the Master-side streaming Drive relay and durable receipt path.
  Drive destination resolution fails closed; the receipt exposes
  `delivery_status`, Drive file ID, HTTPS URL, SHA-256, and size only after
  successful delivery. Evidence: `drive_stream_relay.go`, Drive provider
  bootstrap, receipt tests, and finalization tests. Production destination
  registration and real-job receipts remain live checks below.
- [x] Add typed per-payload `folder_id`, `subfolder_name`, and `filename` fields.
  The shared delivery-plan parser folds them into immutable plan metadata,
  rejects unsafe names/conflicting values/provider secrets, and both buffered
  and streaming Drive uploads honor the routing. Evidence:
  `parser_test.go`, canonical payload parity test, Drive routing tests, and the
  generated OpenAPI schema.
- [x] Keep jobs in `DELIVERING` while required delivery is pending; GET projects
  pending/succeeded delivery state and publishes the Drive receipt only after
  success. PREPARE/finalization idempotency and GET projection are pinned by
  service, plan, and receipt tests.
- [x] `GET` and `HEAD /api/v1/jobs/{id}/artifact` advertise byte ranges; GET
  range requests return correct `206`, body, `Content-Range`, digest, and ETag.
  Evidence: `TestJobArtifact_UsesSubmitScopeOwnershipAndResumableRanges`.
- [x] Align artifact-read authentication for the trusted Producer's operator
  bearer: only artifact GET/HEAD accept either M2M `jobs.submit` or operator
  admin auth; M2M reads remain owner-scoped and admin reads are explicitly
  operator-wide. The live auth mismatch is fixed in code and documented in
  OpenAPI. After deployment, loopback production probes returned HEAD 200 and
  Range 206 using the configured admin bearer; the configured public route still
  needs an end-to-end request from the Producer's allow-listed network.
- [x] Trace reservation, future-plan transfer, worker prefetch, CAS-backed cache
  reuse, and prepared-event telemetry. Success, cancellation, failure,
  persistence, and invalidation cases are covered across DataServer and worker
  tests; `prefetch_completed_at` is set only by a `prefetch_prepared` event.
  Production hit rate remains a live acceptance check below.
- [x] Keep cache-aware worker placement and persistence in the Master contract:
  matcher scores heartbeat-reported `CachedAssetKeys`, PREPARE creates a durable
  worker reservation, same-task FINALIZE refreshes that reservation, and an
  explicit `_placement_pin_worker_id` is persisted and enforced. This avoids
  adding a second affinity mechanism; production CAS reuse remains uncertified.
- [x] Preserve timing-field measurement semantics through task-result storage
  and GET projection: measured zero remains `0`, unavailable measurements are
  `null`, and `encode_fps` is derived only when both inputs are measured.
  `m2m_endpoint_ownership_test.go` pins these shapes; mixed/transcode live
  completeness remains open below.
- [x] Propagate owner cancellation through the durable worker-command outbox:
  `DELETE /api/v1/jobs/{id}` queues `cancel_job` for the latest owning worker;
  worker command/control handlers cancel active task contexts. Unit coverage
  verifies queued command ownership and active worker cancellation. Live
  cancellation certification remains open below.
- [x] Preserve the upstream HTTP status when an asset transfer fails. The
  worker transferer already captured 404/403/etc., but the downloader manager
  discarded `TransferResult` on the failure path, so Master progress recorded
  `http_status=0`. The terminal snapshot now retains the failed result;
  `TestManager_FailedTransferPreservesHTTPStatus` passes under `-race`.
- [x] Carry an upstream `Content-Range` sample with worker asset progress:
  HTTP source and chunked transfer capture a validated header (chunked selects
  the lowest-offset range), protobuf transports it, SQLite migration 187 stores
  it, and progress/prefetch operator views project it beside `http_status`.
  Focused worker, store, gRPC, observability, and pipeline tests pass. Production
  release and a real post-rollout media-fetch sample remain live checks below.
- [x] Treat Master `stale_preparation_fence` and
  `stale_source_certificate_fence` TaskResult ACKs as terminal in the worker,
  deleting the rejected result from its durable outbox. Targeted worker tests
  pass; the signed production image rollout is recorded below.
- [x] Preserve audio on replacement overlay clips. The worker probes each
  materialized overlay for an audio stream; with no other audio, it packet
  copies that overlay audio at its timeline position. When other audio exists,
  it adds an `overlay_audio` track at unity gain (`volume=1`) and uses the
  editorial mixer. No overlay audio is forced to mute.
- [ ] Certify a real PREPARE reservation → GPU overlay work → FINALIZE sequence
  on the same production worker. Local dual-job tests prove same-worker cache
  prefetch behavior but do not exercise the production GPU overlay pipeline.
- [x] Audit the production Master local-storage catalog read-only. All 9,041
  READY/local asset rows (19,798,499,810 recorded bytes) point to missing
  absolute paths; `storage/assets` contains zero files. Overlapping source
  mappings include 8,362 generated `video_segment`, 557 prepared-window, 231
  `drive_deferred`, 76 `drive_public`, 269 `creator_upload`, 87 `file`, 15
  `https`, and 2 rows without a source record.
- [x] Add a read-only startup DB/filesystem integrity check for `READY/local`
  asset rows. It stats each registered `storage_key`, logs missing-file totals
  with a short ID sample, and leaves rows and files unchanged so source-specific
  recovery policy is not guessed. `go test ./internal/audit` and the complete
  `scripts/ci/pre-removal-verify.sh` gate pass. Master image release workflow
  `47167079798` passed all four race shards, build, push, and signing; local
  Cosign verification and Master-only verifier workflow `47168860652` passed.
  Digest `ghcr.io/marcuss-ops/velox-server@sha256:c47460a23bda74d5264d68c5b372ffd47138923d91620e47cb4b939ba4cb3278`
  is running on Master 51 at commit `037466d73a66bb27f3a4e98e1ef51bca6dd7a756`.
  Startup journal reports exactly 9,041 missing files and five sample IDs;
  `/health/ready` remains ready and all DB rows/files remain unchanged.
- [ ] Finish source-specific recovery/retention for the quarantined assets.
  After the 2026-12-04 verified smoke-asset recovery, the live registry has
  8,362 `DELETED`, 676 `QUARANTINED`, and 1 `READY` rows. The remaining
  quarantined records have external source provenance (`creator_upload`,
  `drive_deferred`, `drive_public`, `file`, `https`; some have multiple source
  mappings) and remain untouched until their recovery/retention policy is
  decided. Two separate orphan smoke fixtures had no source or job/worker
  references and were removed after an online SQLite backup; see the dated
  evidence below.
- [ ] Verify Drive source reachability from the production worker and collect
  mixed/transcode `worker_timing`; evaluate fMP4 only after its certification
  gate.

## Live evidence and release

- [x] Publish and verify the artifact-read auth fix from commit `0885107f`.
  Master image workflow `47149587792` passed all four race-test shards, built
  and signed
  `ghcr.io/marcuss-ops/velox-server@sha256:4bc89b45fb4e3e34e650c03d05685b89c52bb7eb3e031982fae9b5306b53ea9c`;
  local Cosign verification and Master-only deploy verification workflow
  `47151902089` passed.
- [x] Apply the signed digest to Master 51 through the canonical
  `with-production-env.sh` + `deploy-production.sh --apply` path. The validator
  passed; `/health` on loopback reports healthy, commit
  `0885107f5afe2d383ca5afdd42d9c0a55f0bde7f`, and gRPC started on port 9000.
  The running Docker image is pinned to the digest above.
- [x] Inspect the registered Drive destination without exposing configuration
  values: `drive-production` is enabled, provider `drive`, and has a folder ID;
  Drive OAuth configuration is present in the materialized runtime env. The
  previous real jobs still lack delivery plans; a new Producer-submitted job
  with a Drive plan is required to certify a successful receipt.
- [x] Re-audit prefetch progress for the two real jobs. `job_ec98223d202038b1`
  has 142 queued, 10 started, and 8 failed asset events; each failed asset has
  a matching runtime source binding to Producer host `77.93.152.122`, but its
  persisted worker progress row has `http_status=0`. `job_6289f9d6e5426dc2`
  has 156 queued, 2 started, and 78 READY asset rows. The worker code fix now
  preserves HTTP status on failed transfers; these old rows will remain
  unchanged and a post-rollout job is needed for live proof.
- [x] Verify the worker HTTP-status preservation fix with the focused test and
  full worker module race suite: `go test -race -count=1 ./...` passed.
- [x] Publish, sign, verify, certify, and deploy the worker HTTP-status
  preservation fix from commit `59e10fb1ce19560ab5445985c6e5ea0a85753420`.
  Worker image release workflow `47154647579` passed all race, build, signing,
  certification, and post-build checks. Cosign verified
  `ghcr.io/marcuss-ops/velox-worker@sha256:1f47f612ef385a311477b853b086022b5e2e00c8b4c0a7553e7ae99789e6f216`.
  Fleet operation `a1f3ca74-2865-4e15-9870-2a48f122dbb6` succeeded for the
  immutable worker ID `host_57_129_132_133`; two smoke operations
  (`47d34832-8e3d-4a53-96f7-1b815a797eb3`,
  `08caa597-9026-4d65-97be-b75825f32ce6`) succeeded, then resume operation
  `e2bfaade-5c84-4502-8c13-9be522f860d8` succeeded. Final inspect reports
  CONNECTED/HEALTHY, 0 active jobs, and a running digest matching the target.
- [x] Build and smoke the local development image `velox-server:local-53393fec`.
  `/health` returned healthy, with gRPC started on the isolated dev port.
- [x] Publish and verify the production image for commit `ceaa674d` through
  `master-image.yml`; digest
  `ghcr.io/marcuss-ops/velox-server@sha256:4cfad7ff38ededadc516041245197294246b3c31ff62d642688d21372771e026`
  passed Cosign verification and the Master-only `deploy.yml` release check.
- [x] Apply that digest to production Master 51 through
  `scripts/operator/with-production-env.sh` and
  `scripts/operator/deploy-production.sh --apply`. The deploy reused the
  active Master runtime configuration in memory, resolved secrets from
  OpenBao, and passed the canonical validator. Post-deploy `/health` reports
  `healthy`, version `1.4.55`, commit `ceaa674d49b1887cb2d67ea1d955ffaf38a2feff`,
  and gRPC started on port 9000; Docker reports the pinned digest above.

- [x] Inspect the live DB records for `job_ec98223d202038b1` and
  `job_6289f9d6e5426dc2`. Neither has a persisted delivery plan or delivery
  row; both artifacts remain `storage_provider=local`, with no Drive receipt.
  These pre-release jobs therefore confirm the old double-hop behavior; a
  post-release real job is still needed to certify the new image's delivery.
- [x] Capture successful artifact `HEAD` and `Range: bytes=0-0` status/headers
  from the deployed Master on loopback. `job_9e21cad8975ab47b` returned HEAD
  200 with `Accept-Ranges: bytes` and Range 206 with
  `Content-Range: bytes 0-0/257321164`; response digest/ETag matched. The
  public hostname returned 403 from the Master host due to its private/VPN/IP
  allow-list policy, so the Producer-to-public-host probe remains open.
- [ ] Capture #40 Content-Range/status for media fetches and a comparable
  cold/warm pair; record workload, sizes, and timings. Master-side metrics do
  not include the object-store response headers.
- [ ] Certify two sequential language jobs with CAS reuse `>=95%` and total
  runtime `<=3m30s` per language, including completed prefetch telemetry.
  The two inspected production jobs show 78 and 71 cache misses, zero hits,
  one deferred prefetch event each, and no future-task reservations.
- [x] From Producer 77, repeat the authenticated HEAD/Range probe against the
  Master artifact route. With the production operator bearer, HEAD returned
  200 and `Range: bytes=0-0` returned 206; unauthenticated HEAD returned 401
  (rather than the former network-policy 403), proving Producer egress is
  allow-listed and artifact auth is aligned. The check used
  `job_9e21cad8975ab47b`.
- [ ] Run and inspect one mixed/transcode production job to prove the worker
  emits and the Master persists measured `decode_ms`, `compose_ms`, `encode_ms`,
  `mux_ms`, `upload_ms`, `frames`, and `encode_fps` for every executed phase.
- [ ] Cancel one active production job and verify the gRPC cancellation reaches
  the owning worker, the task exits, and no FFmpeg/task process remains.
- [x] Publish, sign, verify, certify, and deploy the Content-Range worker +
  Master changes. Worker release workflow `47159046408` passed and its Cosign
  verified digest is
  `ghcr.io/marcuss-ops/velox-worker@sha256:9fb66cb29c0d2655799b86844291b523c726fb50c77cb2337c37c318f402be6b`;
  Master release workflow `47159327634` passed and its Cosign verified digest
  is `ghcr.io/marcuss-ops/velox-server@sha256:b466d1a9f586825b9bd9b4e3c8d89053b8925f842efbba4104ab59ac7517390a`.
  Master-only verifier workflow `47162468266` passed. Master 51 now runs commit
  `f18ce18533d0f4827baf2ddbb0a347c40756a233`, `/health/ready` is ready with
  gRPC on 9000, and live SQLite confirms migration 187 plus the
  `worker_asset_downloads.content_range` column. Worker rollout operation
  `179cd515-31ea-4a14-830e-5cb75d5148b0` succeeded; both smoke operations
  `6112ec18-939f-415f-b09f-4fb786da78fe` and
  `d22eef1e-213f-4aae-8510-39f893aec7fd` succeeded; resume
  `60604092-14ae-410b-9f01-657af16a41da` succeeded. Final worker is
  CONNECTED/HEALTHY, has zero active jobs, and reports the target digest.
  Its first activation timed out because the protected-assets endpoint was
  blocked by the Master IP guard; after adding observed egress
  `57.129.132.133` and Producer `77.93.152.122` to the operator-managed
  `VELOX_ALLOWED_WORKER_IPS`, the next rollout passed. Actual upstream media
  fetch rows and the cold/warm transfer pair remain open below.
- [x] Diagnose the repeated stale-fence acknowledgements from
  `host_57_129_132_133` after the 2026-12-03 09:13 UTC Master restart. They
  refer to jobs already FAILED/CANCELLED in the Master DB (Nov 11–29); the
  worker kept their outbox reports because those ACK error codes were not
  terminal.
- [x] Publish and deploy the signed worker image containing the stale-ACK fix
  through `worker-image.yml` and the canonical FleetController path. Workflow
  `47075568059` passed race tests, image certification, and Cosign verification;
  manifest binds commit `e088b73c`, bundle hash
  `1e1614da885b869956662a42ceb6e9cf061562973cfa0d4279ab58f4c21acb44`, and
  engine SHA `8a93fd3da630527b905a9ce5c2d3d04e70df475861af49e311ff89069ad2a7b7`.
  Fleet operation `a45043f7-d602-4548-afbd-b4c13bd661bf` succeeded with digest
  `ghcr.io/marcuss-ops/velox-worker@sha256:20934f64dc2977386ac8b9ffb64aca6444fe8eb3257c3979a28997439335d99e`;
  two smoke runs succeeded with Drive artifacts, resume succeeded, and the
  worker returned CONNECTED/HEALTHY with zero active jobs. The eight pending
  stale reports were ACKed once each after reconnect; no duplicate replay of
  those report identities followed.
- [x] Run focused DataServer/worker suites and the full-module gate:
  `bash scripts/ci/pre-removal-verify.sh` passed (`go vet ./...`, `go build
  ./...`, and `go test -count=1 -timeout=15m ./...`); complete worker-agent and
  shared module test suites passed. `make verify-main` is not a target in this
  checkout.
- [x] Commit and push the completed atomic change directly on `main`; commit
  `ceaa674d` is confirmed on `origin/main`. Final checklist status is recorded
  by `0bf27b1a`, also confirmed on `origin/main`.

- [x] Add the observed worker and Producer egress addresses to the local,
  permission-0600 operator deployment env and converge Master through the
  canonical OpenBao resolver / `deploy-production.sh --apply` path. The
  resolved server env on Master contains the two expected addresses; local
  `/health/ready` stayed ready after restart. The operator env file is
  gitignored and no credentials were written to the repository.
- [x] Apply the signed startup-integrity release using the canonical deployment
  path. `deploy-production.sh --check` and `--apply` passed; Master runs digest
  `c47460a23bda74d5264d68c5b372ffd47138923d91620e47cb4b939ba4cb3278` and
  reports `ready`, commit `037466d73a66bb27f3a4e98e1ef51bca6dd7a756`, and gRPC
  started on port 9000. The boot journal contains the 9,041-row warning.
- [x] Build and run the local dev image from commit `3daffa8e`:
  `velox-server:local-3daffa8e`, image ID
  `sha256:fdbc75b15fbea7340c250eb626704d8b46be9f2ab972d1866abdf621b69b6463`.
  In an isolated container, `/health` returned `healthy`, commit `3daffa8e`,
  and gRPC started on port 29001; the container and its scratch DB were removed.
- [x] Rebuild, sign, verify, and deploy fresh Master and worker images from
  `main` commit `3daffa8e19a1df1bb37ee599fc8da0ca4236510f`. Master image workflow
  `47173884882` passed all four race shards and build/push/sign; local Cosign
  and Master-only verifier workflow `47175530349` passed. Master digest
  `ghcr.io/marcuss-ops/velox-server@sha256:ca87f00172fc3edb5fa02fc8a959f70231bb652785234f84b0889793a5d651d5`
  is running through the canonical `deploy-production.sh --check/--apply`
  path; health is `ready`, gRPC is started on 9000, and startup again reports
  the 9,041 missing files. Worker image workflow `47173892167` passed test,
  certification, signing, verification, baseline, and real-bootstrap; local
  Cosign verified digest
  `ghcr.io/marcuss-ops/velox-worker@sha256:7dd4adfd4e183771f0a8a0cea11eddb01b4f67c0a24580d08e70189e6b879ae0`.
  Fleet drain `ec92fd34-ba14-4546-8184-f582af3309a4`, update
  `6cc25003-baaf-4a82-b115-9bfbe63d41ab`, smoke runs
  `e86181b9-6e4f-41fa-a780-b38fd3fbfd28` and
  `edbc5f6d-11cc-41c7-93a8-19bdbe22cc72`, and resume
  `4a7c4a5b-0f04-4a54-a679-77072facfe01` all succeeded. Final worker is
  CONNECTED/HEALTHY, readiness `ok`, zero active jobs, and digest-matched.
- [x] Follow up the existing `main-baseline` lint failure (workflow
  `47169272078`): `golangci-lint` reported eight findings in
  `artifact_projection_test.go`, `queue_telemetry.go`, three test imports, and
  two unused helpers in `response.go`. Vet, build, and the complete DataServer
  tests passed; the new `internal/audit` package produced no lint finding.
  Closed 2026-12-07: `buildQueueTelemetry` was split into single-purpose
  projection steps (funlen), the ineffectual `latestPlanVersion` seed was
  removed, the two dead `response.go` helpers were deleted, the sql.ErrNoRows
  check uses `errors.Is`, and the goimports drift (more than the three reported
  — the linter caps repeated issues) was formatted, including the
  `social_direct_publication_store.go` file that landed afterwards. Local
  `golangci-lint run` in `DataServer/` reports `0 issues`.
- [x] Build, sign, verify, certify, and deploy the replacement-overlay audio
  fix from `25bfc37745f495d0164ad253a1917133ef57867e`. Worker image workflow
  `47308265154` passed worker race tests, image build, signing, certification,
  and post-build tests. Digest
  `ghcr.io/marcuss-ops/velox-worker@sha256:869589d8005a407ae2fa75d10e78d59ef8b1143d38c2cd656c80b0060218399b`
  has bundle hash `cd48d7c38514265483d2e9c6304d727215bf90d43ef25b8e302fbd9c1f722b04`
  and engine SHA-256
  `8a93fd3da630527b905a9ce5c2d3d04e70df475861af49e311ff89069ad2a7b7`.
  Local `go build ./...` passed, and the local image
  `velox-worker:local-25bfc377` built with all 23 C++ CTest targets passing.
  Fleet update operation `82ebf989-40bf-4c42-a14d-70308a8b84e9` succeeded;
  resume operation `79b1b2c6-d94b-4f95-a550-a492bfdf5131` passed its fresh
  Level-D smoke. Final inspect reports CONNECTED/HEALTHY, 0 active jobs, and
  the target digest matched.

## Blocchi live — comandi per chiudere (2026-12-07)

Le voci `- [ ]` qui sopra restano aperte perché richiedono il Master 51, un
worker GPU della flotta o il credential M2M del Producer. Da questa macchina
non sono raggiungibili: `ssh root@51.83.0.1` va in timeout e nessun worker è
indirizzabile. **Nessun comando di questa sezione è stato eseguito e nessuna
delle voci è stata simulata.** Il lavoro eseguibile nel repository è invece
chiuso (lint `main-baseline` a `0 issues`, ticket `#26`/`#03`, `#21`
Chronon3d con 10/10 casi CLI verdi).

### 1. Inventario DB sul Master 51 — artefatti `QUARANTINED` e violazioni FK

Da eseguire **sul** Master 51 (il percorso canonico è `--local`, non `ssh`):

```bash
# Percorso del DB effettivamente in uso (systemd è la source of truth).
DB=$(sudo grep -oP '^VELOX_DB_PATH=\K.*' /etc/velox-server.env)
echo "$DB"

# Fotografia degli stati: qui si contano i QUARANTINED.
sudo sqlite3 "$DB" "SELECT status, COUNT(*) FROM artifacts GROUP BY status ORDER BY 2 DESC;"

# Violazioni di integrità referenziale (la cifra 1.406 veniva da qui).
sudo sqlite3 "$DB" "PRAGMA foreign_keys;"
sudo sqlite3 "$DB" "PRAGMA foreign_key_check;" > /tmp/velox-fk-check.txt
wc -l < /tmp/velox-fk-check.txt && head -20 /tmp/velox-fk-check.txt

# Perché sono in quarantena: l'evento che le ha messe lì, non solo lo stato.
sudo sqlite3 -header -column "$DB" \
  "SELECT created_at, aggregate_id FROM outbox_events
    WHERE aggregate_type='artifact' AND event_type='ARTIFACT_QUARANTINED'
    ORDER BY created_at DESC LIMIT 20;"
```

Attenzione: `PRAGMA foreign_keys` a `0` rende il check una fotografia, non un
gate. Accendere il PRAGMA con 1.406 violazioni fa fallire l'avvio del Master,
quindi la decisione (backfill o quarantena esplicita delle righe orfane) va
presa prima, non dopo.

### 2. Coppia cold/warm `Content-Range` per i fetch media

```bash
# SUL Master 51: stato/header della stessa risorsa, fredda e calda.
JOB=<job-id-con-artefatto-locale>
ART=$(sudo sqlite3 "$DB" "SELECT id FROM artifacts WHERE job_id='$JOB' AND status='READY' LIMIT 1;")
for i in 1 2; do
  curl -sS -o /dev/null -D - -H "Authorization: Bearer $OPERATOR_TOKEN" \
    -H 'Range: bytes=0-0' "http://127.0.0.1:${VELOX_MASTER_PORT:-8000}/api/v1/artifacts/$ART/content" \
    | grep -iE '^(HTTP/|content-range|content-length|accept-ranges|etag)'
done
# Poi la stessa coppia DAL Producer (egress 77.93.152.122) sull'host pubblico.
```

Da registrare: payload del job, byte totali, i due `Content-Range`, i tempi.
Le metriche Master non contengono gli header dell'object store: la prova è
solo questa risposta HTTP.

### 3. Job misto/transcode — metriche di fase

```bash
# Dopo un job reale misto, dal DB del Master (una riga per fase eseguita):
sudo sqlite3 -header -column "$DB" \
  "SELECT t.phase, t.duration_ms
     FROM task_phase_timings t JOIN task_attempts a ON a.id = t.attempt_id
    WHERE a.task_id='<task-id>' AND t.phase IN
          ('decode','compose','encode','mux','upload')
    ORDER BY t.phase;"

# frames / encode_fps stanno nel report durevole dell'attempt:
sudo sqlite3 -header -column "$DB" \
  "SELECT debug_json FROM task_attempt_metrics WHERE attempt_id='<attempt-id>';"
```

Atteso: una riga per fase eseguita, con `frames`/`encode_fps` nel JSON del
report. Una fase saltata deve essere assente, non zero. Se uno dei nomi di
fase non compare, il worker non la sta emettendo: è esattamente il difetto che
la voce vuole dimostrare assente.

### 4. Cancellazione di un job attivo

```bash
JOB=<job-id-running>
curl -sS -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" \
  "http://127.0.0.1:${VELOX_MASTER_PORT:-8000}/api/v1/jobs/$JOB/cancel"
# SUL WORKER che lo possiede:
systemctl status velox-worker --no-pager | head -20
pgrep -af 'ffmpeg|velox-worker' || echo 'nessun processo residuo'
```

La prova è tripla: il task esce, il worker riporta CANCELLED, nessun processo
FFmpeg resta vivo.

### 5. Riuso CAS ≥95% e ≤3m30s per lingua

Due job sequenziali della stessa lingua, poi:

```bash
for JOB in <job-1> <job-2>; do
  sudo sqlite3 -header -column "$DB" \
    "SELECT COUNT(*) AS assets,
            SUM(CASE WHEN cache_hit=1 THEN 1 ELSE 0 END) AS hits
       FROM worker_asset_downloads
      WHERE task_id IN (SELECT id FROM tasks WHERE job_id='$JOB');"
done
```

Il riuso è `hits / assets` per il secondo job; il tempo per lingua è la durata
del job nella `jobs` (`completed_at - created_at`). I byte riusati, se servono,
sono in `task_attempt_metrics.bytes_from_local_cache`.

### 6. `GET /api/v1/jobs/{id}` con il credential M2M del Producer

Il credential non è installato su Master 51. Va creato/rifiutato dal Producer,
non sostituito con l'admin token e senza indebolire il controllo di ownership:

```bash
curl -sS -H "Authorization: Bearer $PRODUCER_M2M_TOKEN" \
  "http://127.0.0.1:${VELOX_MASTER_PORT:-8000}/api/v1/jobs/<job-id>" \
  | jq '{worker_timing.waterfall, worker_timing.asset_preparation}'
# Controllo negativo: lo stesso job con un altro owner deve dare 404/403.
```

### 7. Certificazione GPU PREPARE → render overlay → FINALIZE

Serve un worker con GPU: non c'è un percorso CPU equivalente.

```bash
refactored/scripts/with-velox-auth bash -c '
curl -sS "${VELOX_BASE_URL}/api/script/preflight" ...
'
velox scripts/submit-and-poll.sh <payload.json> <project> <idempotency-key>
# Dal Master, durante il run:
sudo sqlite3 "$DB" "SELECT state FROM jobs WHERE id='<job-id>';"
```

## Evidence notes

- Full gate output: `/tmp/velox-pre-removal-verify.txt` (`OVERALL_RC=0`).
- Startup asset-integrity diagnostic: `DataServer/internal/audit/data_layer.go`;
  focused test `TestAuditReportsMissingReadyLocalAssetFilesWithoutMutatingRows`.
- Current Master startup log at 2026-12-03 18:01:45 UTC: `READY/local asset
  storage integrity: 9041 catalog files missing`; the warning confirms rows were
  left unchanged. This check is read-only and intentionally does not choose a
  retention or source-recovery policy.
- Full worker module: `go test -count=1 ./...` passed.
- Full shared module: `go test -count=1 ./...` passed.
- Artifact auth/range test passed after `0885107f`; `go vet` passed for
  `internal/handlers/server/pipeline` and `internal/store`; OpenAPI validation
  passed for `DataServer/api/openapi.yaml`.
- Master DB inspection was read-only. `HEAD`/`Range` HTTP probes returned 401
  before commit `0885107f` because the artifact route was M2M-only. After that
  commit and deployment, the configured admin bearer returned HEAD 200 and
  Range 206 over loopback. A public-host request from the Master itself returns
  403 under the existing private-network/IP allow-list policy.
- Local storage audit was read-only; none of the 9,041 READY/local storage keys
  resolved to a file on the Master, and no files were present under
  `.velox/data/storage/assets`.
- 2026-12-04 targeted orphan cleanup on Master 51: current `assets` contains
  8,362 `DELETED`, 676 `QUARANTINED`, and 1 `READY` rows. Only the two
  quarantined smoke fixtures with no source provenance, media metadata,
  identity catalog, job/worker/smoke references, active config reference, or
  code use were deleted: `smoke_bgm_mp3` (4,386 bytes) and
  `smoke_test_image_320x240_png` (780 bytes). No source-derived quarantined
  rows or deleted historical rows were purged. Before that transaction, an
  online SQLite backup was created at
  `/var/lib/velox/maintenance/asset-registry/velox.db.pre-orphan-smoke-prune-20261204T085252Z`
  (8,387,608,576 bytes; SHA-256
  `1c24c21c8a115e6b21fa9761cb99d0a496cd08ed877dcb1480cc099753c49166`).
  Post-check: both fixture IDs absent and `PRAGMA quick_check=ok`.
- The same day's Level-D smoke/resume gate exposed its configured asset
  `d40894f34839cbf99edd72d3b49c1106560da2ded58ff6df732b5e5587ff8c89` as
  `QUARANTINED` with a missing local file. Its recorded `drive_deferred` source
  was reachable and returned an MP4. Before recovery, a second online DB
  backup was created at
  `/var/lib/velox/maintenance/asset-registry/velox.db.pre-smoke-asset-recovery-20261204T0947Z`
  (8,387,608,576 bytes; SHA-256
  `b9b436f7eec3ceb24a6d5a99b8d1d399e161f7abe2433fac6e98d79a6deefd1c`,
  `PRAGMA quick_check=ok`). The source bytes were restored to the exact
  registered `storage_key` only after confirming size 19,810,935, SHA-256 equal
  to the asset ID, and the existing verified media record (60 s, H.264/AAC,
  1920×1080, 24 fps, 48 kHz stereo). A guarded transaction changed only this
  row from `QUARANTINED` to `READY`; post-check confirms file, size, hash, and
  status. The Level-D resume smoke then succeeded. `foreign_key_check` reports
  1,406 findings before and after the recovery; the count is unchanged.
- The live Master checks remain separate from local code acceptance; this
  checklist does not infer a production 206 or successful Drive receipt from
  local tests.

## 2026-12-07 release and live status

- Master 51 runs `1.4.56`, commit `71e2936bb2f42ed46c633a80039ff2f3fedef832`,
  pinned to
  `ghcr.io/marcuss-ops/velox-server@sha256:e4cbe03e447ec3c78600ea00cd9cb0690d07b06eefc8f61440c5230e8b5961c9`.
  `/health` is healthy,
  `/health/ready` is ready (11 checks), and gRPC is started on port 9000.
- Worker `host_57_129_132_133` is CONNECTED/HEALTHY, ready, not drained, and
  has zero active jobs/slots. Its running, target, and last successful digest
  match `ghcr.io/marcuss-ops/velox-worker@sha256:1f39a3f52dce26e2ea9f84963db71159f99859848358e2c3d09f639fc6875c4e`.
  Fleet drain, update, and resume operations
  (`467c0406-3584-45cc-9012-c0b5f570ba07`,
  `c2ca3127-1a76-4631-b6d6-81e09226ca28`,
  `82a5327f-d096-4fcc-906b-272bddc1204a`) all succeeded. The Level-D smoke
  `smoke-host_57_129_132_133-1796642641907062593` succeeded on 2026-12-07
  11:24 UTC in 7,799 ms.
- The live DB still reports 676 `QUARANTINED` assets and 1,406 rows from
  `PRAGMA foreign_key_check`; no repair or retention policy was applied.
  The DB volume has approximately 48 GB available. These remain maintenance
  work requiring a source-kind disposition policy before any destructive
  cleanup or foreign-key enforcement change.
- `worker_asset_downloads` contains 55,706 rows; the latest fetch was
  2026-12-07 09:09 UTC, before this deployment. Historical rows include 46
  HTTP 206 responses (10 with `content_range` populated), but there are no
  post-release Producer media fetches yet. Do not treat those rows as
  post-release certification.
- Still open for live Producer 77 workloads: post-release media
  `Content-Range`/cold-warm evidence; sequential-language CAS reuse and
  latency; mixed/transcode phase timing; authenticated M2M owner telemetry;
  active-job cancellation; and GPU PREPARE/render/FINALIZE acceptance. The
  current Master/worker release and Level-D resume smoke do not certify these
  workload-specific behaviors.

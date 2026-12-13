# Master 51 / Worker 57 remediation — TODO

**Scope:** this `VeloxEditiingg` checkout only: Master 51 and Worker 57.
Producer 77 and its repository are not reachable from this checkout.

**Initial baseline:** before this work, `main` and freshly fetched `origin/main`
both pointed to `167ce88e8b5be801564a082274896222e3067555`; ahead/behind was
`0/0`. Two pre-existing untracked Codex transcripts are preserved. The six
commit IDs named in
the incident note (`d24448bd`, `cf565186`, `3e441cfd`, `4509c8be`, `59bbdd19`,
`f52a42b5`) are not present in the current Git object database or refs, so
their diffs cannot be cherry-picked from this checkout. Matching behavior
already on `origin/main` will be retained; missing behavior will be
implemented here as new atomic commits.

## Acceptance checklist

- [x] Fetch and compare `main` with `origin/main`; confirm there is no rebase
  or merge required and preserve pre-existing untracked files.
- [x] Check whether the six cited performance commits are available locally;
  record that they are absent rather than fabricate or recreate their SHAs.
- [x] **P0 — Invalid task contract fails immediately.** Validate every
  registered executor input before deciding whether it needs prefetch. When
  validation fails, atomically terminalize the task/job with a stable error
  code and the original validation detail; do not return `PreparationWaiting`
  and do not leave the task eligible for another placement poll.
- [x] **P1 — Cancellation is observable and terminal.** Persist cancellation
  reason/source, completion timestamps, and typed error details; include them
  in `GET /api/v1/jobs/{id}`. Asset preparation failures must report
  `ASSET_PREPARATION_FAILED` with asset ID/SHA rather than an unexplained
  `CANCELLED` state.
- [x] **P1 — Reconcile terminal prefetch state in the same event path.** When
  a future asset plan or asset transfer becomes terminal/cancelled, reconcile
  the owning task and job immediately and idempotently; avoid waiting for the
  periodic watchdog. Preserve active-task and retry semantics.
- [x] **Performance audit — Master (code-level scope).** OAuth-first Drive
  resolution and session-pointer relay are implemented here; asynchronous
  DeliveryRunner already exists. TaskResult now clears capacity cooldown and
  wakes placement immediately. The 30s backoff remains for genuine capacity
  rejection to prevent reoffer storms. Production shadow evidence is recorded
  below; enforce remains gated on three real jobs processed after promotion.
- [x] **Performance audit — Worker (code-level scope).** Prefetch defaults to
  6 with the 8-slot downloader retaining foreground capacity; source
  certification and window preparation use prefetch slots. Parallel ranges,
  pooled HTTP, early render-slot release, non-media probe skipping, and
  single-pass upload hashing already exist on baseline. Fail-closed output
  verification remains intact.
- [x] Add cancellation/error diagnostics and completion time to the OpenAPI
  contract; validate the updated spec.
- [x] Make Worker signature verification retry only the transient
  `no signatures found` response from GHCR after signing. The retry keeps the
  repository identity and OIDC issuer checks strict.
- [x] Run targeted tests, full Master/Worker builds, and full module test
  suites. Resolve failures caused by this work; record any independently
  pre-existing failures precisely.
- [x] Publish signed Master/Worker images through repository workflows,
  deploy only to 51/57 via canonical paths, and verify health, worker identity,
  digest, and zero active jobs after rollout. Latest Master image evidence is
  recorded below; Worker 57 remains on its verified digest.
- [x] Update this checklist with commit IDs, test results, deployed digests,
  and the final status of every reachable item.

## Release and deployment evidence

- Code commit: `d65e9ea0` (`fix(master-worker): terminalize stalled asset jobs`).
- Worker signature visibility retry: `72d5094d`.
- API contract documentation: `626e2bd8` (deployed Master source commit).
- Master image workflow `48646083281`: success; Cosign verification passed for
  `ghcr.io/marcuss-ops/velox-server@sha256:f9914c7c6f703693a3f1f0eb58957ded7f4106e470078a0a779f8e5b4b9a29c7`.
- Master 51 deployed via `scripts/operator/deploy-production.sh --apply
  --local`. `/health` and `/ready` report commit `626e2bd8`, version `1.4.61`,
  and healthy/ready. Migration 190 columns `error_code`, `cancel_reason`, and
  `cancel_source` are present. Final read-only counts: zero jobs in
  PENDING/READY/LEASED/RUNNING/RETRY_WAIT and zero RUNNING deliveries.
- Worker image workflow `48645754416`: success after the bounded Cosign
  visibility retry; signature verification passed for
  `ghcr.io/marcuss-ops/velox-worker@sha256:f782576679462b7fd5e1ea1c889628a5a8ee0baf65ce129872748441cfa4fcfd`.
- Worker 57 deployed through FleetController operation
  `6b28206a-2a47-41c6-b9ef-194116b78ae4`. Final card: immutable ID
  `host_57_129_132_133`, CONNECTED, HEALTHY, READY, active_jobs=0, running and
  desired digests match `f7825766…`.
- Verification: `go vet ./...`, `go build ./...`, and `go test -count=1 ./...`
  all pass in both modules. Targeted endpoint, asset reconciliation, invalid
  contract, OAuth ordering, worker phase, and OpenAPI validation checks pass.
  `scripts/ci/test-worker-image-freshness.py` and shellcheck of the changed
  signing step pass.

## Remaining gated / external work

- [x] **Shadow preflight for blob promotion.** The Master journal contains 14
  real artifact finalizations on 2026-12-10 with
  `[BLOBSTORE] promote shadow rename_eligible=true`; there are zero
  `rename_eligible=false` and zero `promote rename fallback` events in the
  captured journal window. Three representative successful video jobs were
  `job_a78c8d6f712561df` (341,566,711 bytes),
  `job_ac1841b9c9251486` (640,620,375 bytes), and
  `job_1bfdc74d54602151` (722,998,929 bytes). The effective mode remains
  `shadow` for these observed runs (the production env file then omitted
  `VELOX_PROMOTE_MODE`; the code default was `shadow`).
- [ ] **Enforce canary.** `VELOX_PROMOTE_MODE=enforce` is enabled on Master 51
  at 2026-12-10 21:20 UTC after the shadow preflight above. The service
  is running signed image
  `ghcr.io/marcuss-ops/velox-server@sha256:dfd4016b0e7f62be6237bf2d8b3c2f4ae2015d303fa560a227c3581c0c3c6157`
  from commit `8130cb5779f7f05cfe11e807ee4b6528f1b43af6`. `/health` is
  `healthy`, `/ready` is `ready`, the installed env retains `enforce`, and
  Worker 57 reconnected as immutable ID `host_57_129_132_133` on the previously
  verified digest `f782576679462b7fd5e1ea1c889628a5a8ee0baf65ce129872748441cfa4fcfd`.
  The new image logs successful enforce renames with `copy_bytes`. No real
  video job has run since this new instrumentation image was deployed. One
  valid video completed with enforce already active; it is recorded below as
  1/3. The malformed-plan job below is not an enforce canary.
  Complete this checkbox only after three real video jobs succeed and Master /
  Worker remain healthy; record their job IDs and confirm there is no rename
  fallback. Roll back to `shadow` if any artifact finalization fails.
- [x] **Enforce canary job 1/3.** `job_babae28e131bc136` (`Bel-n e Stefano:
  una storia d-amore davanti a tutti`) ran after `enforce` was activated,
  completed `SUCCEEDED` at `21:35:52Z`, and produced verified `READY` artifact
  `bba8c5a3b54ee90f2280c6ea39d507c8` (554,541,992 bytes). Its Drive delivery
  completed `SUCCEEDED` with remote ID `1fO4hHXNhN_f7nmW8qC9T50Z_TpemBekx`.
  The Master journal from 21:20–21:48 UTC contains no `promote rename fallback`
  event. This job ran before the new success-log instrumentation was deployed,
  so the explicit `[BLOBSTORE] promote enforce rename=success` record is still
  to be captured. Master is healthy/ready and Worker 57 is CONNECTED with
  `active_task_count=0`. Two more video successes are required.
- [ ] Producer 77 must send current Drive SHA-256/size to the prewarm endpoint.
  Its repository and host are explicitly outside this checkout and were not
  changed.
- Pre-existing CI follow-up: `make verify` failed at `ratchet-sql` on
  `DataServer/internal/assetreconcile/assetreconcile_probe.go` (2 violations)
  and `assetreconcile.go` (10 violations). The same failure is recorded on
  baseline commit `167ce88e`; neither file differs in this task. All focused
  Go tests/builds and the Master image release passed.

- [x] **Invalid-contract fail-fast observed in production.** Job
  `job_19b9c7a3b3c800b7` was created at `21:44:26Z` and terminalized as
  `FAILED` at `21:44:44Z`, with `error_code=TASK_CONTRACT_INVALID`, a populated
  `completed_at`, and precise `source_range_out_of_bounds` diagnostics for
  segments 29 and 93. This proves it did not remain in the placement retry
  loop. It is a malformed input and is not one of the three valid-video enforce
  canary jobs.

- Production startup logged the existing asset-reconciliation probe result
  `ready_local=8 sampled=8 missing=7 size_mismatch=0`. No automatic repair was
  run. A read-only catalog/filesystem check found four missing historical
  `direct_social_upload` files and three missing `drive_deferred` clips; the
  eighth sampled asset is present. None of these seven asset IDs is present in
  `job_asset_refs` for canary job `job_babae28e131bc136`, so they did not affect
  its result. The data discrepancy remains unmodified; check any affected
  asset's source before relying on it.

## External boundary

- [ ] Producer 77 must send current Drive SHA-256/size to the deployed prewarm
  endpoint. This action is not reachable here and must not be simulated by
  editing another repository or host.
- [ ] The stream-duration correction and damaged clip cleanup mentioned in
  the incident note belong to Producer 77 and are outside this task.

## Progress log

- 2026-12-10: baseline and commit availability checked; no local rebase needed.
- 2026-12-10: invalid registered task contracts now fail and terminalize the
  READY task/job atomically with a stable code and validation detail.
- 2026-12-10: cancellation writes completion/error/cancel metadata; the
  client-scoped polling response exposes it. Terminal asset preparation
  failures reconcile from the lifecycle event path with asset ID/SHA evidence.
- 2026-12-10: relay session pointer and OAuth-first Drive resolution fixed;
  TaskResult clears capacity cooldown and wakes placement immediately.
- 2026-12-10: worker prefetch capacity defaults to 6 (asset downloader remains
  8), and video source certification/window preparation map to prefetch slots.
- 2026-12-10: full `go vet ./...` and `go build ./...` pass in both modules;
  full `go test -count=1 ./...` passes in both modules. Targeted endpoint,
  reconcile, invalid-contract, OAuth ordering, and worker phase tests pass.
- 2026-12-10: signed Master 51 and Worker 57 images deployed by digest; health,
  readiness, worker identity, migration, and zero active render/delivery counts
  verified. Production journal audit found 14 successful shadow-mode blob
  promotions, all same-filesystem rename-eligible (including three videos of
  341–723 MB); no false eligibility or rename fallback was observed. At
  21:20 UTC, `VELOX_PROMOTE_MODE=enforce` was activated on Master 51 with zero
  active jobs; Master health/readiness and Worker 57 CONNECTED/ready were
  rechecked. The three-job enforce canary remains in progress pending real
  video submissions. Producer 77 handoff and source-media repair remain
  outside this checkout.
- 2026-12-10: `blobstore.PromoteDurable` now logs successful enforce renames
  with copied-byte equivalent; `resolve-master-env.sh` validates and renders
  `VELOX_PROMOTE_MODE`, and local canonical deployment preserves the currently
  active mode. The OpenBao mock test passes for default, enforce, and invalid
  values; local `deploy-production.sh --check --local` resolved `enforce` and
  passed without mutation. Store tests and full DataServer build pass; signed
  image `dfd4016b…` is deployed on Master 51. The first canonical invocation
  selected the old digest because its systemd environment file overrode the
  command-line image setting; no unverified image was left running. A corrected
  canonical invocation used a temporary restricted environment file and the
  required explicit version, then installed the signed digest above. Final
  verification confirmed the image, runtime commit, health, readiness,
  `enforce` mode, and Worker 57 reconnect.
- 2026-12-10 21:44 UTC: production invalid-plan job
  `job_19b9c7a3b3c800b7` ended `FAILED/TASK_CONTRACT_INVALID` in 18 seconds;
  DB evidence includes both segment paths, exact error detail, and completion
  time.
- 2026-12-10 21:48 UTC: signed Master digest
  `dfd4016b0e7f62be6237bf2d8b3c2f4ae2015d303fa560a227c3581c0c3c6157`
  deployed through `scripts/operator/deploy-production.sh --apply --local`;
  `/health` and `/ready` return healthy/ready at commit
  `8130cb5779f7f05cfe11e807ee4b6528f1b43af6`. Worker 57 authenticated and
  reconnected; its running and desired digest still match
  `f782576679462b7fd5e1ea1c889628a5a8ee0baf65ce129872748441cfa4fcfd`.
  The installed env and container retain `VELOX_PROMOTE_MODE=enforce`.

## Final rollout record — 2026-12-11

- Published changes are on `main` through
  `6b8727ed00e4eb595370d7e6b7d7af1643c32f43`; local `main` and
  `origin/main` matched at final review. Commits include the Master delivery
  lifecycle / Worker capacity fixes, migration 191, the existing-store SQL
  ratchet cleanup, patched Go dependencies, and Worker release-identity and
  drain-certificate fixes. The production deployment was not inferred from
  GitHub publication: both services were checked on the running hosts.
- Master 51 runs the signed image
  `ghcr.io/marcuss-ops/velox-server@sha256:d0e115b763204aee74f832b7527bb0562c727c529b5198b85c2203096f1ba3f6`.
  Its container image reference matches that digest; `/health` reports
  healthy and `/ready` reports ready on version `1.4.62`, runtime commit
  `4b97d951b2d172f43376f2a4d48315f1148c5c6e`. Migration 191 is applied and
  `jobs.cancelled_at` exists. `VELOX_PROMOTE_MODE=enforce` remains installed.
- Worker 57 was updated in place without changing immutable worker ID
  `host_57_129_132_133`. The final signed image digest is
  `sha256:1c472ccecd814dd5ab2bc50018066149d0ef768733ccde0d0f46fbf5e096784c`;
  its embedded release identity points to this repository commit, version
  `1.4.62`, protocol v3, capability schema 1. Certification report
  `/home/pierone/evidence/worker-57-v1.4.62-final4/report.json`, run
  `cert-20261211T103604Z-296337`, is **PASS U01–U06**. It records legacy
  pre-update identity acceptance, HTTP 202, automatic drain at zero active
  work, successful update cascade, exact target digest and fresh Level D
  smoke, then return to connected/placement-eligible state. The final status
  poll showed the worker ready with zero active jobs/slots.
- Verification: Worker release workflow `48764608272` succeeded, including
  image signing and certification. Full CI run `48764216632` for the same
  source commit completed **successfully** (including `make verify`).
  `main-baseline` run `48764216683` failed only at golangci-lint with nine
  findings in pre-existing DataServer files: three `errorlint`, two `funlen`,
  three `goimports`, and one `unused`. The flagged source lines predate this
  work; none is in the changed lines. Track these as a baseline cleanup
  follow-up rather than attributing them to this rollout. Focused Worker and
  Master tests, full Go module tests/builds before the dependency-only bump,
  post-bump vet/build, shared module tests, `go mod verify`, ratchet SQL,
  Worker image freshness and certification scripts passed. The one-iteration
  transfer benchmark was 281.13 MB/s single-stream and 268.16 MB/s chunked;
  it does not establish a before/after pooling gain.
- Asset reconciliation: one missing Drive source was restored and verified
  against SHA-256 and size. Six other missing/mismatched sources (four
  `direct_social_upload`, two `drive_deferred`) had no job references and
  were quarantined using the canonical reconciliation path; they were not
  marked valid. A subsequent dry-run reported no further local findings.
- **Open as of the 2026-12-11 snapshot; superseded by the dated live records
  below:** blob promotion enforce had 1/3 real-video successes, and chunked
  direct assembly remained in `shadow`. Producer 77 prewarm/E2E and live
  renewal of a long-running task lease were not yet observed. No missing asset
  was fabricated and neither canary was inferred from unit tests.

## Follow-up — linear placement validation (2026-12-11)

- Cherry-picked only `b1ace8682` from `origin/integration/20261211` onto
  `main` as `12578a30850d529a4edc011beb7d063d954d3559`. This restores the
  linear placement index in `validateCopyOnlyPlan`, the final-output staging
  helpers, and the 500/1,000-placement regression coverage. The focused test
  passed (`0.012s`); the 1,000-placement benchmark measured `169118 ns/op`,
  `82480 B/op`, 7 allocs/op. The commit is pushed to `origin/main`.
- Worker image release workflow `48857734819` completed successfully for
  that exact source commit. Worker race tests, image build, signature
  verification, and certification passed. Published image digest:
  `sha256:b80bebb7d06cca8ab444ebddac2637101cc1cced7b050802626eb9deccba0dd0`
  (version `1.4.62`). This proves the artifact is releasable; it does not
  prove Worker 57 is running it.
- Worker 57 deployment and the three real Belén video canaries remain
  pending. The Producer live-auth probe `make auth-check` fails closed because
  `/etc/pipelinegen/pipelinegen.env` is unavailable in this environment. No
  production update or job submission was attempted.
- Do not cherry-pick `9239abdb` yet: `main` still defaults both
  `VELOX_PROMOTE_MODE` and `VELOX_CHUNKED_DIRECT_ASSEMBLY` to `shadow`, and
  the required live video canaries have not run. Keep `PlacementTag` in the
  Producer until the Worker 57 deployment and 10x canary have passed.
- Keep `origin/integration/20261211`: the residual diff includes
  `internal/publisher/probe_error.go` and a shared-transport change in
  `internal/worker/asset_transferer.go` (159 changed lines total across those
  files). They were inspected and remain uncherry-picked pending separate
  review; deleting the branch would discard useful work.
- The requested `refactored/docs/tickets/cross-repo-waste-audit-20261211/`
  ticket paths are not present in this checkout. This existing Master/Worker
  ticket remains the current record; no external ticket is marked closed.

## Live follow-up — 2026-12-11 20:07 UTC

- Cherry-pick `12578a30850d529a4edc011beb7d063d954d3559` restores the O(n)
  anchor-placement validation on `main`. The focused test passed, and the
  1,000-placement benchmark measured `169118 ns/op`, `82480 B/op`, and 7
  allocations/op.
- Worker 57 was updated without changing immutable worker ID
  `host_57_129_132_133`. Fleet operation
  `6b5e632c-c628-4923-97b1-240f86b3db94` completed; the worker reached READY on
  `sha256:b80bebb7d06cca8ab444ebddac2637101cc1cced7b050802626eb9deccba0dd0`
  (v1.4.62), and the post-update Level-D smoke passed. The previous paragraph
  recording deployment as pending is superseded by this live evidence.
- The Producer 77 host is reachable over SSH. All five Belén payloads passed
  online preflight. The mismatched Stefano image was restored in place in the
  existing Drive ID; a direct download verified SHA-256
  `ec415c6b20126e6163dd8227ad774932557fce61a13dba984ec6dffbe4b873a1` and
  size 77,652 bytes. The PostgreSQL asset row was backed up before updating
  only its Drive location; canonical ambiguity query now returns zero rows.
- Belén job `job_1797018553807148600_4e9b1ba7`
  (`belen-01-images-enabled-20261211`) reached scene generation, semantic
  extraction, translation, and voiceover, then failed at 70% in
  `COMPILING_AUDIO`: `render_audio_plan encode timed out`. No Drive content
  mismatch recurred. Three `media.stock` jobs were still running during this
  attempt; retry and the next two real videos await a drained queue and a
  stable host.
- As of this 2026-12-11 20:07 UTC note, `VELOX_CHUNKED_DIRECT_ASSEMBLY`
  remained `shadow`; the later 2026-12-12 record below supersedes that state.
  `PlacementTag` removal still requires the separate 10x placement canary.
  `origin/integration/20261211` remains intact because its wider residual diff
  has not been fully reconciled.
- CI for this documentation commit's parent passed the regular CI and all
  architecture checks. `main-baseline` still reports the known nine lint
  findings. `nightly-jobs-smoke` lacks its `VELOX_ADMIN_TOKEN` secret and fails
  at preflight; neither failure is caused by the placement fix.

## Live follow-up — 2026-12-12: direct assembly enforce

- Master 51's persistent systemd journal was inspected for the five successful
  Belén jobs from 2026-12-11:
  `job_68a4f3a03972b7d6`, `job_d3f8b891988fe201`,
  `job_3c3e21d3629ce9ea`, `job_cb1302d93d735ef5`, and
  `job_68e0d2955edfa345`. All five were `SUCCEEDED`; each has a
  `[CHUNKED] direct assembly shadow match` and a
  `[BLOBSTORE] promote enforce rename=success` record. There were zero direct
  assembly shadow mismatch or fallback records and zero promotion rename
  fallback records in this five-job window. The fourth job logged transient
  chunk write/retry errors before its final shadow match and successful
  promotion; the job and artifact completed successfully.
- After that 5/3 shadow-match preflight, `VELOX_CHUNKED_DIRECT_ASSEMBLY=enforce`
  was installed in `/etc/velox-server.env` on Master 51 and the service was
  restarted. The container reports both `VELOX_PROMOTE_MODE=enforce` and
  `VELOX_CHUNKED_DIRECT_ASSEMBLY=enforce`; `/health` returned healthy on
  v1.4.62, commit `4b97d951b2d172f43376f2a4d48315f1148c5c6e`. A pre-change
  copy of the env file is retained as
  `/etc/velox-server.env.bak-20261212-chunked-direct-assembly`.
- Main now has the targeted `9239abdbc` config validation/default fix,
  cherry-picked as `d9699d79`, plus `047b04fa`, which aligns `FromEnv` runtime
  defaults to `enforce` (the cherry-pick alone did not change
  `config_runtime.go`). Both commits are pushed. The worker direct-source HTTP
  client now reuses the shared pooled transport in `0d305875`, also pushed.
- The five runs do not close every adjacent operational item: their tasks were
  too short to demonstrate lease renewal; prewarm telemetry showed 36–39%
  speculative bytes unused and did not explicitly report a zero SHA-mismatch
  counter; and the single-worker deployment does not establish a cache-aware
  placement percentile. Keep those claims open pending the specific evidence.
- `origin/integration/20261211` was reviewed but not deleted. The earlier
  three-dot diff measured changes from the merge base, not the current tree
  difference. A direct tip-to-tip comparison (`git diff origin/main
  origin/integration/20261211`) reports 73 changed paths (1,604 insertions,
  1,217 deletions). Main already contains the independently landed runtime
  enforce defaults, pooled transport and linear placement validation. The
  integration tip also changes delivery scheduling, prefetch diagnostics,
  asset reconciliation, cancellation migration and worker publisher paths;
  it deletes the main asset-storage reconciliation implementation, so merging
  the branch would regress main. `probe_error.go` and its tests have no
  production callers and remain deferred. Keep the branch; review any desired
  residual as a focused main-based change rather than merging this divergent
  tree.

## Worker 57 storage cleanup — 2026-12-12

- Before cleanup, `/` had 115 GB free and `/var/lib/velox-worker` used 1.7 GB.
  The worker asset cache (1.4 GB), current prejob evidence (202 MB), prepared
  windows (33 MB), render-failure diagnostics, and 4 GB system journal were
  inspected and retained; they are live cache or useful operational evidence.
- Removed 16 unreferenced historical Worker images by digest. Kept the running
  image `sha256:b80bebb7…` and the immediately preceding rollback image
  `sha256:1c472cce…`; the older `sha256:f7825766…` and other intermediate
  images were removed. The active Worker container was not restarted. Available
  disk increased from 115 GB to 119 GB; `velox-worker` remains active and its
  container health is `healthy`.
- Seven exited Docker container records from June/July remain listed by
  `docker ps -a`, but the daemon returned “no such container” for their IDs on
  inspect/removal. No filesystem-level container cleanup was attempted.
- After the pooled-transport rollout on 2026-12-13, removed the obsolete
  `sha256:1c472cce…` image. Kept the active `sha256:dcd53ef2…` image and the
  previous known-good rollback `sha256:b80bebb7…`. Worker 57 remained healthy;
  `/` reports 118 GB free. The stale exited-container records and operational
  caches remain untouched.

## Worker 57 pooled transport rollout — 2026-12-13

- Worker image workflow `48951803287` passed worker race tests, image build,
  signing and verification, and immutable-digest certification for source
  commit `0d305875d390060ae23892093883aca21a54491e`. Published image digest:
  `sha256:dcd53ef2d4bbe6a20e38d9a19cc9ac009c4c934c0ed71e8e279263dd1126da51`
  (version `1.4.62`).
- FleetController update operation
  `a8d3ce80-d583-4494-aa40-7463761179e1` completed `SUCCEEDED`. The live
  WorkerCard reports `CONNECTED/HEALTHY`, zero active jobs/slots, and
  `digest_match=true` for the published digest above. The direct-source asset
  client now runs with the shared pooled HTTP transport on Worker 57.

## Live follow-up — 2026-12-13

- **Direct assembly enforce canary: 3/3.** Master 51 was restarted at
  2026-12-12 08:20:33 UTC after installing
  `VELOX_CHUNKED_DIRECT_ASSEMBLY=enforce`. The first three real Belén video
  jobs afterward all completed with a verified `READY` final artifact and a
  successful Drive delivery:

  | Job | Completed UTC | Artifact bytes | SHA-256 | Delivery |
  |---|---|---:|---|---|
  | `job_ee193248a178eb7e` | 2026-12-12 09:40:35 | 651,312,692 | `513f0918a03613f52790e51d8849f26659c9bc43fcbd8eccc877a8595e258604` | `SUCCEEDED` |
  | `job_60d5dc7cca6d6cb8` | 2026-12-12 12:12:19 | 672,307,312 | `dce200fec5959556d970d779503d7ac7fa38c4e95167906c048162a31023d7bf` | `SUCCEEDED` |
  | `job_82ff261d5629c25c` | 2026-12-12 13:48:59 | 663,935,058 | `cfc0c0aee8bb42eda6ca8e6bd8f91382f8ad7268f2f13a841489333ffc66046` | `SUCCEEDED` |

  All three used the chunked master-stream upload path. Across their journal
  window there were 3 `[BLOBSTORE] promote enforce rename=success` records,
  zero direct-assembly fallback records, zero shadow-mismatch records, and
  zero promotion fallback records. This closes the direct-assembly enforce
  video canary and exceeds the blob-promotion 3/3 threshold. It does not
  certify the separate 10x PlacementTag canary.
- **Social resolver URL corrected on Master 51.** The installed URL had been
  `https://api.instaedit.org/api`, while the client appends `/api/v1/...`,
  producing a duplicated `/api` path and 404. The runtime base is now
  `https://api.instaedit.org`; a bearer-authenticated POST to the resulting
  resolver path reached the InstaEdit handler (422 for the intentionally
  empty test body instead of 404). Master was restarted at 2026-12-13 08:23Z;
  `/health` is healthy, `/ready` is ready, and Worker 57 reconnected healthy.
  Producer-to-Master `GET /api/v1/social/channels` with its real M2M key and
  workspace remains to be verified; the Producer host refused the available
  SSH key, so no M2M secret was copied or exposed.
- **New read-only storage alert:** Master startup reported
  `ready_local=260 sampled=200 missing=101 size_mismatch=0`. No storage
  reconciliation `--apply` was run. Classify the sampled missing references
  against the live source before deciding whether any repair is warranted.
- **Lease renewal evidence:** Master logs contain 157 accepted
  `TaskLeaseRenewal extended task` events since 2026-12-10. For task
  `4864ccba-159a-4aa3-833a-de03e0df6542` in `job_82ff261d5629c25c`, the
  post-renewal database row showed `SUCCEEDED`, revision 7, and expiry
  `2026-12-12T14:18:21Z`, exactly 30 minutes after the accepted renewal at
  13:48:21Z. Targeted Master store/gRPC and Worker lease-renewal tests passed.
  This verifies Master acceptance and persistence, but does not certify one
  task running beyond the initial 30-minute TTL or renewal continuity through
  a Master restart; investigation of the two historical lease-loss incidents
  also remains open.

## Live follow-up — 2026-12-13: Master local storage reconciliation

- The earlier 101/200 startup sample was expanded with a read-only scan of
  the live database and asset directory. The canonical dry-run found 161
  `external_missing_file` rows, all `clip` assets with `drive_deferred`
  provenance. It found no size mismatch, out-of-root key, or ephemeral asset.
  None of the 161 assets was referenced by an active job; 59 had no historical
  `job_asset_refs`, while the remaining references belonged only to terminal
  jobs (126 SUCCEEDED, 62 CANCELLED, 6 FAILED references).
- Before changing rows, an online SQLite backup was written to
  `/var/lib/velox/maintenance/asset-registry/velox.db.pre-missing-drive-deferred-quarantine-20261213T090224Z`
  (8,785,268,736 bytes); `PRAGMA quick_check` returned `ok`.
- The canonical
  `velox-admin reconcile-local-storage --apply --limit 50000` path proposed
  only `QUARANTINED` for these externally sourced missing copies. It applied
  161 rows and skipped 0. No asset rows, source records, or files were deleted.
- Post-apply dry-run scanned 110 remaining READY/local assets and reported
  zero missing files, size mismatches, or out-of-root paths. The live registry
  now has 8,362 DELETED, 843 QUARANTINED, and 110 READY/local assets. Master
  `/ready` reports `status=ok`, `db=ok`, `migrations=ok`; the container remains
  healthy. The quarantined Drive-backed assets remain available for later
  source-specific re-materialization if a job needs them.

## Live follow-up — 2026-12-13: WorkerCard and lease incident boundary

- At 09:12 UTC, the Master admin WorkerCard for immutable ID
  `host_57_129_132_133` reported `CONNECTED`, `HEALTHY`, software `v1.4.62`,
  and `digest_match=true`. The running digest was
  `sha256:dcd53ef2d4bbe6a20e38d9a19cc9ac009c4c934c0ed71e8e279263dd1126da51`,
  the signed image built from `0d305875d390060ae23892093883aca21a54491e`;
  the previous digest was `sha256:b80bebb7…`. The update operation completed
  `SUCCEEDED` at 08:20:14 UTC. This confirms the pooled transport release is
  live. At the card read, four task slots were occupied, so no additional
  production canary was started.
- The WorkerCard had recent Master-stream EOF / connection-refused messages
  around 08:23 UTC, after the Master restart. By 09:12 UTC the worker had a
  fresh heartbeat, an active session and running tasks; the transient
  disconnect had recovered. No restart or corrective action was taken on the
  Worker.
- Read-only history for the two 2026-12-09 lease-loss clusters shows Master
  `TASK_RUNTIME_DISAPPEARED` events with `reason_code=heartbeat_missing`,
  followed by `LEASE_EXPIRED` attempts. Historical Worker sessions/logs for
  that interval are unavailable on Master 51. The evidence supports loss of
  runtime heartbeats/renewal delivery but does not distinguish an executor
  stall from worker-process/session interruption or a host event. Do not
  change TTL/heartbeat behavior without Worker-side evidence; retain the
  incident root cause as open pending Worker 57 journal evidence.

## Release and rollout — v1.4.63 — 2026-12-13

- Canonical version bump is commit `b3656b7baa659a06323eafc3e676bcb5118373b8`
  with annotated tag `v1.4.63`. Worker release run `49092262552` passed race
  tests, image build, Cosign signing/verification, baseline and real-bootstrap
  certification. Its pinned digest is
  `ghcr.io/marcuss-ops/velox-worker@sha256:51cb9b12b75e52e8ffd600268b9652ef3986af08cc6361b39286404de392c4bf`.
- Master tag release run `49093310723` passed all four race-test shards, image
  build and Cosign signing. Its pinned digest is
  `ghcr.io/marcuss-ops/velox-server@sha256:f59cb2af4fafbcb99fa886ca665f7f0d8c3be07cb197905ef84554c5d146cd7e`.
  Release verification run `49094089872` resolved both version tags and
  passed keyless Cosign verification.
- FleetController updated Worker 57 through operation
  `deploy-host_57_129_132_133-1797154995448765137` (`SUCCEEDED`). The live
  WorkerCard then reported `CONNECTED/HEALTHY`, `v1.4.63`,
  `digest_match=true` for the pinned Worker digest, and zero active jobs.
- Master 51 was updated locally at 09:46 UTC through
  `scripts/operator/deploy-production.sh --local --apply`. The live container
  runs the pinned Master digest above; `/health` reports version `1.4.63`,
  commit `b3656b7baa659a06323eafc3e676bcb5118373b8`, and `/ready` reports
  `status=ready` with gRPC started. Both
  `VELOX_PROMOTE_MODE=enforce` and
  `VELOX_CHUNKED_DIRECT_ASSEMBLY=enforce` remained active.
- The first deployment preflight correctly stopped before modifying the
  production env because the OpenBao materializer did not carry
  `VELOX_CHUNKED_DIRECT_ASSEMBLY`. Commit `27bdc9d5` updates the local deploy
  helper and OpenBao resolver to preserve and validate that rollout mode. The
  subsequent local preflight and apply passed without dropping the setting.

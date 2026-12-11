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

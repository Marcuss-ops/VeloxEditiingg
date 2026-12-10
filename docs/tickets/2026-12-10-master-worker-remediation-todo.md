# Master 51 / Worker 57 remediation — TODO

**Scope:** this `VeloxEditiingg` checkout only: Master 51 and Worker 57.
Producer 77 and its repository are not reachable from this checkout.

**Baseline:** `main` and freshly fetched `origin/main` both point to
`167ce88e8b5be801564a082274896222e3067555`; ahead/behind is `0/0`. The
working tree has no tracked changes. Two untracked Codex transcripts were
present before this work and are being preserved. The six commit IDs named in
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
  rejection to prevent reoffer storms. Shadow-to-enforce remains gated on the
  documented three-video canary and is not enabled by default.
- [x] **Performance audit — Worker (code-level scope).** Prefetch defaults to
  6 with the 8-slot downloader retaining foreground capacity; source
  certification and window preparation use prefetch slots. Parallel ranges,
  pooled HTTP, early render-slot release, non-media probe skipping, and
  single-pass upload hashing already exist on baseline. Fail-closed output
  verification remains intact.
- [x] Run targeted tests, full Master/Worker builds, and full module test
  suites. Resolve failures caused by this work; record any independently
  pre-existing failures precisely.
- [ ] Publish signed Master/Worker images through repository workflows,
  deploy only to 51/57 via canonical paths, and verify health, worker identity,
  digest, and zero active jobs after rollout.
- [ ] Update this checklist with commit IDs, test results, deployed digests,
  and the final status of every reachable item.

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

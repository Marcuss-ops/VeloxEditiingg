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
- [ ] **P0 — Invalid task contract fails immediately.** Validate every
  registered executor input before deciding whether it needs prefetch. When
  validation fails, atomically terminalize the task/job with a stable error
  code and the original validation detail; do not return `PreparationWaiting`
  and do not leave the task eligible for another placement poll.
- [ ] **P1 — Cancellation is observable and terminal.** Persist cancellation
  reason/source, completion timestamps, and typed error details; include them
  in `GET /api/v1/jobs/{id}`. Asset preparation failures must report
  `ASSET_PREPARATION_FAILED` with asset ID/SHA rather than an unexplained
  `CANCELLED` state.
- [ ] **P1 — Reconcile terminal prefetch state in the same event path.** When
  a future asset plan or asset transfer becomes terminal/cancelled, reconcile
  the owning task and job immediately and idempotently; avoid waiting for the
  periodic watchdog. Preserve active-task and retry semantics.
- [ ] **Performance audit — Master.** Compare current `main` against the
  requested behaviors: shadow-to-enforce, Drive stream relay session pointer,
  OAuth-first Drive resolution, asynchronous delivery runner, immediate
  placement wakeup, and removal of the `capacity_full` cooldown. Keep changes
  already present; implement only missing behavior and add targeted tests.
- [ ] **Performance audit — Worker.** Compare current `main` against bounded
  prefetch concurrency, parallel ranges, pooled HTTP transport, early render
  slot release, correct executor resource pools, probe skipping for non-media,
  and avoiding duplicate upload hashes. Keep current foreground capacity and
  fail-closed output verification intact.
- [ ] Run targeted tests, full Master/Worker builds, and release gates required
  for the changed surfaces. Resolve failures caused by this work; record any
  independently pre-existing failures precisely.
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
- 2026-12-10: implementation and test results will be appended as each item
  is completed.

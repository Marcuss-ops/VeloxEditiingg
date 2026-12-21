# 07 — Residual remediation plan (baseline `234ba0be` + `98f1cfd7`, v1.4.90)

This document opens tickets 01–06 at the current repository HEAD and lists every
problem that is still present in code, with the exact evidence and a complete,
file-by-file resolution procedure. Nothing here has been applied yet: it is the
implementation plan for the residual work after the 2026-12-19 canary
(`6e9f35a1`).

## Baseline: what already landed after the audit baseline `6e9f35a1`

| Ticket / SG | Commit | What it did | Still open |
|---|---|---|---|
| SG-37 (worker) | `5bc1d650` | `MediaAudioSampleRateHz` / `MediaAudioChannels` added to `worker_events.proto` (fields 37, 38) and to both worker senders | master-side persistence and admission comparison |
| SG-37 (master) | `fa8c59e4` | normal `prefetch_prepared` path records the two fields | only inside the `media_metadata_json` blob |
| SG-36 | `395ca623` | `ProbeMode` (`ProbeMetadata` / `ProbeExact`), `-count_frames` only in exact mode, prefetch uses metadata mode | probe level is not selectable/persistable per request, no request coalescing, video-shaped validity predicate for audio-only |
| SG-38 | `9636eb64`, `d193170e`, `234ba0be` | `195_job_required_asset_transfers.sql`, `196_backfill_required_asset_transfers.sql`, recovery reconciliation writes the logical table | cross-job join, no cache-hit evidence source, `/prefetch` summary fields missing |
| SG-35 | `3f3a4d69` | stage timing log lines on PREPARE intake | not correlated by run/task/attempt/plan hash, no worker-side phases, not exported as metrics |
| SG-46 | `98f1cfd7` | `GET /api/v1/jobs/by-idempotency-key/:key`, `/by-correlation/:correlation_id`, `GET /api/v1/jobs?idempotency_key=|correlation_id=`, client-scoped via `creator_forwardings` | FINALIZE key not resolvable, no index behind the OR-query, no blocking-cause in the response, no admin mirror |
| SG-42 | `2c33ce1e` | `RecordWorkerAssetMediaEvidence` derives status exclusively; a late `IDENTITY_ONLY` event cannot downgrade a `MEDIA_VERIFIED` row | invariant to preserve in R3 writes |
| release | `234ba0be` | bumped `VERSION.txt` to v1.4.90 | `RemoteCodex/BUILD_INFO.json` still v1.4.89 → CI guard fails |

Ordering constraint (unchanged): read-only inspection first, then Master 51
compatible-read deploy, then Worker 57, then enable mandatory audio constraints.

## Resolution status (updated 2026-12-21, v1.4.93)

| Item | State | Evidence / commit |
|---|---|---|
| R1 BUILD_INFO drift | done | `fcc2ad46`, `7cada756`, `5c7551fa` (regenerated with `./scripts/generate-build-info.sh` only) |
| R2 probe level + coalescing + kind-aware validity | done | `ae329d5a` (probe level in sidecar schema 4, singleflight on `context.WithoutCancel`), `e4275267` (images no longer require duration), tests `TestVerifiedManifestMetadataHitNeverSatisfiesExactRequest`, `TestVerifiedManifestCoalescesConcurrentProbeRequests`, `TestVerifiedManifestCanceledFollowerDoesNotAbortSharedProbe` |
| R3 audio facts + plan profile + track rules | done | `58208b19` (proto 37–39, migration 197, atomic persist), `2b152503` (issue precision `worker_media_metadata_unverified` vs `worker_audio_facts_missing`, profile comparison, `REJECTED audio_track_ambiguous` for measured multi-track without selection, `0` = unknown not ambiguity, recovery parity `audio_track_count <= 1`) |
| R4 durable asset references | done | `ff97a00b` (198/199, no-delete ingest, cache-hit evidence, `/prefetch asset_evidence`), `2b152503` (logical id primary + content alias + refs fallback), `203_repair_orphaned_transfer_evidence.sql` (in-flight repair for legacy downloads without task binding; uses only the job's own refs) |
| R5 lookup + blocking_reason + admin mirror + indexes | done | `72d0478e`, `f81cadb3` (FINALIZE-key table 201, indexed source/correlation lookups 200, `blocking_reason`/`blocking_assets` on status and lookup, `GET /api/v1/admin/jobs/lookup`) |
| R6 structured phase timings + metrics | done | `7866bf3c` (table 202, intake + worker lifecycle rows, `/status phase_timings`), `velox_job_phase_duration_seconds{phase,outcome}` (`internal/metrics/collector_job_phases.go`, bounded labels, observed from intake and gRPC lifecycle) |
| R7 limiter enforcement | code done; benchmark open | `48cf4eed` (per-phase limiter, effective limits in heartbeat), `phase_limiter_test.go` (peak == configured for max 1/2/3, cancelled waiter, `SetMax` wake, snapshot parity). Remaining: the 1→2→3 concurrent-assembly benchmark on Worker 57 (operational, no code). |

Residual items that are explicitly **not** code in this repository: the
Producer 77 "call the lookup before retrying a lost PREPARE/FINALIZE
response" client change, and the Worker 57 progressive concurrency benchmark.



---

## R1 — P0 release blocker: `BUILD_INFO.json` is stale against `VERSION.txt`

### Evidence

- `VERSION.txt` = `v1.4.90` (bumped by `234ba0be`).
- `RemoteCodex/BUILD_INFO.json` = `version: v1.4.89`, `git_commit: 7e5b2ec2`,
  `built_at: 2026-12-19T13:45:27Z`.
- `scripts/ci/check-architecture.sh` §9 (`BUILD_INFO.json ↔ VERSION.txt SSOT
  drift guard`) exits 1 on HEAD:

```text
BUILD_INFO.json version drift:
  RemoteCodex/BUILD_INFO.json   version=v1.4.89
  VERSION.txt                   VERSION=v1.4.90 (expected version=v1.4.90)
```

- Additionally the worker source changed after the last regeneration
  (`5bc1d650`, `395ca623`), so `source_hash` in `BUILD_INFO.json` no longer
  describes the worker code that would be built from this tree.

### Why it is a defect

The worker image copies `RemoteCodex/BUILD_INFO.json` verbatim into the image
(`scripts/ci/test-worker-image-freshness.py` asserts the `COPY`). A worker
image built from HEAD would advertise `v1.4.89` / `7e5b2ec2` and a stale
`source_hash` in its release identity, so the Master's release-identity gate
would either reject the worker or accept a mis-labelled binary. The
architecture guard is red on HEAD today.

### Complete fix

1. Run `./scripts/generate-build-info.sh` (the script is the single owner of
   the file; do not hand-edit it) so that `version` mirrors `VERSION.txt`,
   `git_commit` = current HEAD and `source_hash` = working tree hash.
2. Commit it as `chore(build): regenerate v1.4.90 worker metadata`, alone, so
   the release identity maps to exactly one commit.
3. Verify:
   - `bash scripts/ci/check-architecture.sh` exits 0.
   - `python3 scripts/ci/test-worker-image-freshness.py` passes.
   - `git show --stat HEAD` touches only `RemoteCodex/BUILD_INFO.json`.

### Acceptance

The guard passes on `main` and `BUILD_INFO.json.version == VERSION.txt`.

---

## R2 — P1 (SG-36): probe level is a constant, not a contract; no coalescing; audio-only validity is wrong

### Evidence

- `internal/publisher/manifest_verified_cache.go`
  - line 39–40: `verifiedManifestCacheSchema = 3`,
    `verifiedManifestProbeLevel = "metadata"`.
  - line 110: `ComputeVerifiedLocalManifest` always probes with
    `ProbeMetadata`. There is no API to request an exact, frame-counted
    manifest through the verified path.
  - line 168–176: `loadVerifiedManifestSidecar` rejects any entry whose
    `ProbeLevel != "metadata"`, so an exact result can never be recorded or
    read back.
  - line 129: `m.FfprobeValid = probe.HasVideo && probe.HasAudio && ...`.
    For a **legitimate audio-only** asset (e.g. `final_audio`) and for a
    **legitimate mute video**, this predicate is false even though the media
    is valid. `worker/prefetch_lifecycle.go:180` already computes the correct
    kind-aware predicate (`preparedAssetMediaVerified`), so the two disagree
    and any other consumer of `OutputManifest.FfprobeValid` (telemetry report,
    `internal/telemetry/report_builder.go`) records a false negative.
- `internal/publisher/manifest_ffprobe.go` line 22–27, 108, 137: the mode
  exists and defaults to exact for certifying callers — this part is correct
  and must not change.
- No request coalescing exists anywhere in `publisher` (no `singleflight`, no
  keyed in-flight map): two concurrent prefetch/prewarm callers for the same
  content spin two `ffprobe` processes. When coalescing is added, the leader's
  run must not be cancelled by the first follower that gives up.

### Complete fix

1. **Mode-aware API** (`manifest_verified_cache.go`):
   - `func ComputeVerifiedLocalManifestWithMode(ctx, path, expectedSHA256 string, expectedSize int64, mode ProbeMode) (*OutputManifest, error)`.
   - Keep `ComputeVerifiedLocalManifest` as `…(ctx, path, sha, size, ProbeMetadata)`; update the single prefetch caller
     (`internal/prefetch/prepared.go:159`) to stay on metadata.
   - Bump `verifiedManifestCacheSchema` to 4 and store
     `probe_level` = `"metadata"` | `"exact"`, `frame_count`,
     `frame_count_exact`.
   - Load rule: an entry satisfies a request iff
     `entry.probe_level == requested` **or** the entry is `exact` and the
     request is `metadata`. A `metadata` entry must never satisfy `exact`. Any
     schema mismatch is a miss (no migration of sidecars; they are disposable
     acceleration artefacts).
   - In `ProbeMetadata`, `nb_frames` may populate `VideoFrameCount` but
     `VideoFrameCountExact` must stay `false`; only `-count_frames` sets it
     true (already the case in `parseFfprobeDetails`, pin it with a test at
     the manifest level, not only the parser level).
2. **Kind-aware validity**: add `ManifestMediaVerified(kind string, m *OutputManifest) bool` in `publisher` implementing exactly the rules already in
   `prefetch_lifecycle.go:180-197` (audio requires `AudioCodec`, duration,
   `AudioSampleRateHz>0`, `AudioChannels>0`; video requires codec + dims +
   duration; image requires dims). Use it for `FfprobeValid` instead of the
   hard-coded video+audio conjunction, and delete the worker-local duplicate so
   there is one predicate. Keep `HasAudio`/`HasVideo` flags verbatim in the
   sidecar so audio-only, mute-video and final-output are distinguishable.
3. **Request coalescing** (in-process, per worker):
   - Key: `(cacheRoot, sha256, sizeBytes, probeLevel)`. Value: an in-flight
     struct with `done chan struct{}`, `manifest`, `err`.
   - Leader runs `ffprobe` under `context.WithoutCancel(ctx)` plus its own
     bounded timeout (existing `mediaProbeTimeout`), so a cancelled follower
     cannot kill the shared run. Followers `select` on `<-done` and on
     `<-ctx.Done()`; a cancelled follower returns `ctx.Err()` without affecting
     the others. Remove the key under a `defer` when the run ends.
   - Cache lookup happens before joining the in-flight map (fast path).
4. **Persistence safety** unchanged: a read-only cache mount must still not fail
   a prepared asset (`_ = persistVerifiedManifestSidecar(...)` at line 137).
   The sidecar keeps SHA + size + mtime (`ModTimeNS`) and file replacement
   (same path, new bytes) must keep missing the cache.

### Tests (worker, `go test -race ./internal/publisher/... ./internal/prefetch/...`)

- MP4 video-only (valid, no audio): `ManifestMediaVerified("video", …) == true`,
  `MediaVerified` for `"audio"` false.
- audio-only M4A (`final_audio` shape): metadata probe yields rate/channels,
  sidecar round-trips, `ManifestMediaVerified("audio", …) == true`.
- full output (video+audio), 1920×1080: unchanged exact validation path.
- truncated file: ffprobe error or invalid duration → not admitted.
- probe timeout: classified as `ErrProbeTimeout`; sidecar is **not** written.
- file replacement between runs: sidecar miss because size/sha/mtime differ.
- cold vs warm cache: second call performs zero `ffprobe` invocations
  (inject a fake probe counter).
- two concurrent callers, same key: exactly one probe.
- follower cancelled while leader runs: leader still completes, second
  follower still succeeds.
- metadata hit never satisfies exact: prime sidecar with `metadata`, call
  with `ProbeExact`, assert a real probe ran.

### Acceptance

Parity check requested by SG-36: run the admission + assembly path on a
representative fixture with the metadata probe and with the exact probe and
assert identical admission decisions and identical output manifest counts;
`-count_frames` runs only on exact callers.

---

## R3 — P1 (SG-37): audio facts never leave the JSON blob, and admission never compares them

### Evidence

- `proto/velox/control/worker_events.proto:141-142` has
  `media_audio_sample_rate_hz = 37`, `media_audio_channels = 38` (highest
  previously used field was 36; no reserved range conflict in the message).
- Master writes both fields **only** inside `media_metadata_json`:
  `DataServer/internal/grpcserver/handler_prefetch_lifecycle.go:50-63`
  (per-asset prepared) and `:153-168` (prewarm). `store.WorkerAssetMediaEvidence`
  (`store_asset_identity_catalog.go`) has no audio fields and migration
  `193_worker_asset_media_evidence.sql` added no audio columns.
  Consequences: SQL-level evidence cannot filter on them, and the blob is not
  validated.
- `DataServer/internal/assets/admission_preflight.go:75-95` (READY_WORKER):
  admits when `mediaVerified && same kind && durationUS > 0`. It does **not**
  require an audio stream, sample rate or channels, and does not compare them
  with the plan.
- `DataServer/internal/store/store_admin_assembly_recovery.go:575-596`
  (`recoveryNonVideoAssetVerified`): the legacy path
  (`assets` + `asset_media_metadata`) *does* require
  `audio_sample_rate>0 AND audio_channels>0` (line 584) but the identity-catalog
  fallback checks only `duration > 0 && metadata_verified==1 && status=='MEDIA_VERIFIED'`.
  Two admission paths for the same asset disagree.
- The required profile **is** declared by the contract:
  `shared/contract/compiled_render_plan_v2_validation.go:302-306` requires
  `final_audio.sample_rate_hz == 48000` and `channels == 2`;
  `preparation_quality_policy.go:50-51` holds the same default. So "confrontare
  col profilo richiesto" has a concrete source of truth.
- Rule not yet implemented anywhere: `0`/absent means *unknown* (never assume
  48 kHz/stereo); missing data → targeted verification, incompatible data →
  reject the asset.

### Complete fix

1. **Migration `197_asset_identity_audio_facts.sql`** (additive, legacy-safe):
   ```sql
   ALTER TABLE asset_identity_catalog ADD COLUMN audio_sample_rate_hz INTEGER NOT NULL DEFAULT 0 CHECK(audio_sample_rate_hz >= 0);
   ALTER TABLE asset_identity_catalog ADD COLUMN audio_channels INTEGER NOT NULL DEFAULT 0 CHECK(audio_channels >= 0);
   ALTER TABLE asset_identity_catalog ADD COLUMN audio_track_count INTEGER NOT NULL DEFAULT 0 CHECK(audio_track_count >= 0);
   UPDATE asset_identity_catalog SET
     audio_sample_rate_hz = COALESCE(CAST(json_extract(media_metadata_json,'$.audio_sample_rate_hz') AS INTEGER),0),
     audio_channels       = COALESCE(CAST(json_extract(media_metadata_json,'$.audio_channels') AS INTEGER),0),
     audio_track_count    = COALESCE(CAST(json_extract(media_metadata_json,'$.audio_track_count') AS INTEGER),0);
   ```
   Old rows stay valid (`IDENTITY_ONLY`, zeros = unknown). Do not rewrite 193.
2. **Worker**: also transport `audio_track_count` (new proto field, next free
   number) so the Master can tell "one planned track" from "ambiguous multi-track".
   In `worker_claim_prewarm.go:345-362` and `prefetch_lifecycle.go:110-130`
   populate it from `MediaProbe.AudioTrackCount`. The kind classification
   (`preparedAssetKind`) already handles audio-only vs mute-video; extend it to
   return `audio`, `video_mute`, `video_with_audio` and reject
   `audio_track_count > 1` unless the plan names the track (see step 5).
3. **Master write path** (`handler_prefetch_lifecycle.go` both branches): pass
   `AudioSampleRateHz`, `AudioChannels`, `AudioTrackCount` in
   `store.WorkerAssetMediaEvidence`; `RecordWorkerAssetMediaEvidence`
   (`store_asset_identity_catalog.go:92`) writes the columns, the JSON blob,
   SHA, size, revision, kind, worker_id, status and timestamp in the **same**
   statement/transaction. Reject stale revisions (already enforced) and keep
   `media_metadata_json` for audit only. Preserve the SG-42 invariant landed in
   `2c33ce1e`: status stays exclusively derived by the probe outcome and a late
   `IDENTITY_ONLY` event can never downgrade a `MEDIA_VERIFIED` row.
4. **One admission predicate** shared by `AdmissionPreflight` and
   `recoveryNonVideoAssetVerified`:
   - audio kinds require: `has_audio`, `audio_codec != ''`, `duration_us > 0`,
     `audio_sample_rate_hz > 0`, `audio_channels > 0`,
     `media_metadata_verified == 1`, `verification_status == 'MEDIA_VERIFIED'`.
   - If any audio field is `0` and identity/media are otherwise verified →
     `PENDING_VERIFICATION` with issue `worker_audio_facts_missing`
     (targeted verification), **not** `READY_WORKER`.
   - If the plan declares a required profile (read `final_audio.sample_rate_hz`
     / `.channels` from the compiled plan; do not hard-code 48000/2 inside the
     admission layer) and the measured values differ →
     `REJECTED` with issue `audio_profile_incompatible`.
   - `video_mute` is admitted only when the plan does not require an audio
     stream for that asset; a final output that requires audio with
     `has_audio == false` is `REJECTED`.
   - Multi-track: admit only when the plan selects the track; otherwise
     `REJECTED` with issue `audio_track_ambiguous`.
5. **Plan plumbing**: add the required audio profile to
   `AssetAdmissionRequirement` (e.g. `RequiredAudioSampleRateHz`,
   `RequiredAudioChannels`, `AudioRequired bool`) and fill it where the
   compiled plan is projected into admission requirements
   (`handlers/server/pipeline/asset_admission.go`). Zero values mean "not
   specified" (compare nothing, still require positive measured facts for
   audio kinds).
6. **Order of rollout** (already required by SG-37): deploy the Master reading
   the optional fields and persisting them first, then the Worker sending them,
   then switch the mandatory constraint on only after coverage is verified with
   a counter of audio rows with zero facts.

### Tests (Master, `go test -count=1 ./internal/store/... ./internal/assets/...`)

- migration upgrade from a pre-197 fixture: old rows keep `IDENTITY_ONLY` and
  zeros; new rows persist the three columns atomically with SHA/size/revision.
- malformed media, absent audio stream, stale revision, duration mismatch
  (the four cases named in ticket 02 acceptance, currently only partially
  covered by `store_assets_verified_test.go:72`).
- audio facts `0` → `PENDING_VERIFICATION`; then a late event with 48000/2 →
  `READY_WORKER` without a second FINALIZE.
- 44100/1 against a plan requiring 48000/2 → `REJECTED`
  `audio_profile_incompatible`.
- mute video admitted only when the plan allows it; multi-track rejected when
  the plan does not select a track.
- recovery path and normal admission return the same decision for the same
  row (table test over both call sites).

### Acceptance

The two admission code paths agree on every fixture; no audio-kind asset can
reach `READY_WORKER` without measured rate/channels; mismatch against the plan
profile is terminal; unknown values never default to 48 kHz/stereo.

---

## R4 — P1 (SG-38 / ticket 04): job asset references are still lossy and can cross job boundaries

### Evidence

- `job_asset_refs` primary key is `(job_id, worker_id, asset_key)`
  (`132_asset_download_progress.sql:40-51`): it is the per-job projection of a
  *physical* transfer. Two logical assets that share the same `asset_key`
  still collide here; `ON CONFLICT … DO NOTHING` silently drops the second
  association (this is the original SG-38 defect, still present in the
  `job_asset_refs` INSERT of `196_backfill_required_asset_transfers.sql:4-10`
  and of `reconcileJobAssetRefsFromManifest`
  in `store_admin_assembly_recovery.go:527-551`).
- The logical table `job_required_asset_transfers` (195) fixes the key, but its
  writers join `worker_asset_downloads d ON LOWER(d.sha256)=LOWER(r.sha256)`
  **without binding `d` to the job** (`196…:12-24`,
  `store_admin_assembly_recovery.go:552-567`). `worker_asset_downloads` is keyed
  `(worker_id, asset_key)` globally and is shared across jobs, so a transfer
  row that belongs to another job (or another job's task) with the same SHA is
  attributed to this job. That is a false reference, not a cache hit.
- `IngestAssetDownloadProgress` (`store_asset_download_progress.go:148-160`)
  runs `DELETE FROM job_asset_refs WHERE worker_id=? AND asset_key=?` and the
  same DELETE on `job_required_asset_transfers`, then re-inserts only the
  `jobRefs` carried by the incoming progress message. Progress messages are
  per-transfer, not per-all-jobs: one message that lists a single job's refs
  deletes the associations of every other job sharing that transfer. This
  violates ticket 04 acceptance ("Multiple jobs sharing one transfer retain all
  references", "Stale progress cannot delete unrelated job references").
- No explicit cache-hit evidence exists. The canary's unmatched item
  (`job_12bcee1f86944f84`, 165 required / 305 refs) has a fresh
  `MEDIA_VERIFIED` identity for the exact SHA+size and was counted in the 165
  worker cache hits, but no `worker_asset_downloads` row, so neither table gets
  a row for it.
- `/prefetch` (`prefetch_diagnostic.go:84-150`) exposes `assets.*`,
  `plan_assets`, `manifests.*`, `blocking`, `items`, but none of the required
  counters `required_logical`, `verified_logical`, `unique_content`,
  `missing_evidence`, `actual_downloads`.
- `ListPrefetchDownloadRecords` (`prefetch_diagnostic.go:163-181`) drives the
  join from `job_asset_refs`, so an asset that only has a logical row (second
  logical ID on a shared transfer, or a cache-hit association) is invisible in
  the diagnostic.

### Complete fix

1. **Migration `198_job_required_asset_transfer_evidence.sql`** (additive):
   ```sql
   ALTER TABLE job_required_asset_transfers ADD COLUMN evidence_source TEXT NOT NULL DEFAULT 'download';
   ALTER TABLE job_required_asset_transfers ADD COLUMN verified_at TEXT NOT NULL DEFAULT '';
   ALTER TABLE job_required_asset_transfers ADD COLUMN transfer_generation INTEGER NOT NULL DEFAULT 0;
   ALTER TABLE job_required_asset_transfers ADD COLUMN job_revision INTEGER NOT NULL DEFAULT 0;
   CREATE INDEX IF NOT EXISTS idx_job_required_asset_transfers_sha
       ON job_required_asset_transfers(job_id, matched_sha256);
   ```
   `evidence_source` ∈ `download` | `cache_hit` | `media_verified`.
2. **Never delete on progress ingest.** Replace the DELETE+INSERT in
   `IngestAssetDownloadProgress` with:
   - upsert of the physical `worker_asset_downloads` row (already guarded by
     `transfer_generation` / `checkpoint_sequence`), then
   - upsert only the `jobRefs` present in the message, keyed by
     `(job_id, worker_id, asset_key)` for `job_asset_refs` and by
     `(job_id, asset_id, worker_id, asset_key)` for
     `job_required_asset_transfers`, with `transfer_generation = excluded`
     only when it is `>=` the stored one.
   - A removal request must be explicit (an explicit `cancelled`/revoked list),
     never inferred from absence. Add a test: two jobs share a transfer; a
     progress message for job A leaves job B's rows intact.
3. **Job-scoped reconciliation join.** In both `196`'s replacement migration
   and `reconcileJobAssetRefsFromManifest`, bind the download row to the job:
   ```sql
   JOIN tasks t ON t.job_id = r.job_id
   JOIN worker_asset_downloads d
     ON d.task_id = t.task_id AND LOWER(d.sha256) = LOWER(r.sha256)
   WHERE d.hash_verified = 1 AND d.state IN ('READY','CACHE_HIT')
   ```
   and keep the old cross-job JOIN only as an explicit `evidence_source =
   'shared_cache'` case that requires the transfer to be referenced by this
   job's own refs. Prefer: no join without `d.task_id` in this job's task set.
   Because `196` has already been applied on any deployed Master, ship the
   correction as `199_reconcile_required_asset_transfers_job_scoped.sql` and
   leave `196` untouched (checksum stability, same rule used for migration 142).
4. **Explicit cache-hit association.** Add a writer that records
   `(job_id, asset_id, worker_id, asset_key, transfer_id='', evidence_source='cache_hit', matched_sha256, verified_at)`
   when the Master has, for that exact job revision and worker:
   - a fresh `asset_identity_catalog` row with `verification_status='MEDIA_VERIFIED'`
     and matching SHA+size+kind (content evidence), **and**
   - a worker progress/event report with `cache_hit=true` for the same
     `(worker_id, asset_key, sha256)` (availability evidence).
   Ticket 03's invariant stays absolute: a cache-hit flag alone never becomes
   content evidence; the row is written only when both halves exist. For the
   canary's unmatched item this produces the missing row and closes ticket 04.
5. **Idempotent, conflict-refusing transaction.** `INSERT … ON CONFLICT(job_id, asset_id)
   DO UPDATE SET transfer_id/matched_sha256/evidence_source/verified_at
   WHERE excluded.matched_sha256 = job_required_asset_transfers.matched_sha256`.
   If the incoming `matched_sha256` differs from the stored one for the same
   `(job_id, asset_id)`, abort the transaction and log
   `asset_transfer_identity_conflict` — never overwrite identity.
6. **Diagnostic surface.**
   - Rewrite `ListPrefetchDownloadRecords` to drive from `job_required_assets`
     → `LEFT JOIN job_required_asset_transfers` → `LEFT JOIN
     worker_asset_downloads` (by worker+asset_key, and by task when present) →
     `LEFT JOIN asset_identity_catalog`.
   - Add to `/prefetch` a top-level `asset_evidence` object:
     ```json
     "asset_evidence": {
       "required_logical": 165,
       "verified_logical": 165,
       "unique_content": 150,
       "missing_evidence": 0,
       "actual_downloads": 12,
       "missing_asset_ids": [],
       "conflicts": []
     }
     ```
     where `required_logical` = rows in `job_required_assets` for the job's
     accepted manifest revision, `verified_logical` = rows in
     `job_required_asset_transfers` with a matching SHA and a
     verified/ready/hash_verified transfer **or** a valid cache-hit evidence
     row, `unique_content` = distinct `matched_sha256`, `actual_downloads` =
     distinct non-empty `transfer_id` (or `worker_asset_downloads` rows with
     `cache_hit=0`), `missing_evidence` = required minus verified.
   - Bound `missing_asset_ids` (first 50) and keep the endpoint read-only.

### Tests (Master)

- Two logical asset IDs on the same SHA, one download row: both logical rows
  exist in `job_required_asset_transfers`, one in `job_asset_refs`, and
  `/prefetch` reports `required_logical=2`, `verified_logical=2`,
  `unique_content=1`, `actual_downloads=1`.
- Two jobs sharing one transfer: job A progress does not delete job B refs;
  stale checkpoint does not delete anything.
- Cross-job join: a download row belonging to job B's task with the same SHA is
  **not** attributed to job A.
- Cache hit with `MEDIA_VERIFIED` identity on the job's worker produces a
  `cache_hit` row; identity-only (no media verification) produces none.
- Identity conflict (same `(job_id, asset_id)`, different SHA) is refused and
  the transaction rolls back.
- Migration replay from a 195/196 database: 199 applies cleanly and leaves the
  legacy fixture valid (mirror the legacy-upgrade pattern used for 142/193).

### Acceptance

For the canary job, `/prefetch` reports `missing_evidence = 0` with
`required_logical = 165`, and every required asset resolves to either a
transfer or an explicit cache-hit association.

---

## R5 — P1 (SG-46): the landed lookup covers PREPARE but not FINALIZE, and it does not say what blocks

### Evidence (landed in `98f1cfd7`)

- `DataServer/internal/handlers/server/pipeline/routes.go:84-90` mounts
  `GET /api/v1/jobs/by-idempotency-key/:key`,
  `GET /api/v1/jobs/by-correlation/:correlation_id` and
  `GET /api/v1/jobs?idempotency_key=|correlation_id=`, all before `/:id`, and
  delegates to `GetSubmittedJob` after resolving the forwarding row
  (`job_lookup.go`).
- `GetCreatorForwardingBySourceJobIDForClient`
  (`internal/forwardingstore/forwardingstore_query.go`) resolves only rows of
  `creator_forwardings` that carry `external_client_id = <caller>` and match
  `source_job_id = <key>` **or** `json_extract(payload_json,'$.correlation_id') = <key>`.
  That covers a lost `POST /api/v1/jobs` or `POST /api/v1/jobs/pre` from the
  M2M Producer. It does **not** cover:
  - a lost `POST /api/v1/jobs/:id/finalize`: its key is
    `runtime_finalize_idempotency_key` inside the task spec payload
    (`job_prepare_finalize.go:215-241,290`), which is not in
    `creator_forwardings` and therefore unreachable by the lookup;
  - a job created by the CreatorPush/InstaEdit path
    (`POST /api/v1/creator/jobs`), which has no `external_client_id`;
  - an operator lookup for another client's key (no admin mirror).
- The query matches `source_job_id = ? OR json_extract(payload_json,'$.correlation_id') = ?`
  with no supporting index: `creator_forwardings` has no index on
  `(external_client_id, source_job_id)` nor an expression index on
  `correlation_id`, so it is a scan per lookup.
- The response is the `GetSubmittedJob` projection: it returns `job_id`,
  `status`, `dispatch_status`, but not whether the missing piece is the
  Producer's `POST /finalize` or an asset. `dispatch_status` values
  `waiting_runtime_assets`, `stock_preparation_requires_finalize`,
  `prefetch_queued` exist (`job_prepare_finalize.go:59-64`,
  `enqueue_persistence.go:374-388,568`) but they are not accompanied by the
  blocking asset (id/role) nor by an explicit
  `awaiting_producer_finalize`.
- The same gap exists on `GET /api/v1/jobs/:id/status` and on the FINALIZE
  response: neither states `blocking_reason`.

### Complete fix (incremental on top of `98f1cfd7`)

1. **Index the existing query** (migration `200_forwarding_lookup_indexes.sql`):
   ```sql
   CREATE INDEX IF NOT EXISTS idx_creator_forwardings_client_source
       ON creator_forwardings(external_client_id, source_job_id);
   CREATE INDEX IF NOT EXISTS idx_creator_forwardings_client_correlation
       ON creator_forwardings(external_client_id,
            json_extract(NULLIF(payload_json,''), '$.correlation_id'));
   ```
   Split the OR into two indexed lookups (source first, correlation fallback)
   so SQLite can use one index per query.
2. **FINALIZE key lookup.** Add a small additive table (migration 201):
   ```sql
   CREATE TABLE IF NOT EXISTS job_finalize_keys (
       idempotency_key TEXT PRIMARY KEY,
       job_id          TEXT NOT NULL,
       task_id         TEXT NOT NULL,
       created_at      TEXT NOT NULL
   );
   CREATE INDEX IF NOT EXISTS idx_job_finalize_keys_job ON job_finalize_keys(job_id);
   INSERT OR IGNORE INTO job_finalize_keys (idempotency_key, job_id, task_id, created_at)
   SELECT json_extract(s.payload_json,'$.runtime_finalize_idempotency_key'),
          t.job_id, t.task_id, t.created_at
     FROM tasks t JOIN task_specs s ON s.task_id = t.task_id
    WHERE COALESCE(json_extract(s.payload_json,'$.runtime_finalize_idempotency_key'),'') <> '';
   ```
   Populate it wherever `runtime_finalize_idempotency_key` is written
   (`runtime_finalize.go:542`, `job_prepare_finalize.go:290`), in the same
   transaction. Key reuse with a different plan keeps the existing rule:
   refuse (409 `idempotency_key_reused`), never overwrite the mapping.
   Extend `LookupSubmittedJob` to fall back to this table and return
   `phase: "FINALIZE"`.
3. **`blocking_reason` on status, lookup and finalize responses.** Compute one
   enumerated field: `awaiting_producer_finalize`, `waiting_runtime_assets`
   (plus `blocking_assets: [{asset_id, role, state}]`, bounded to 10),
   `prefetch_queued`, `worker_prefetch_in_progress`, `finalize_queued`,
   `finalize_waiting_assets`, `succeeded`, `failed`. Source of truth is the
   task spec presence of `runtime_finalize_idempotency_key` /
   `runtime_assets_pending` plus the required-asset evidence from R4, not log
   parsing. This is what tells an operator whether the 77 must POST /finalize
   or whether an asset is missing.
4. **Admin mirror**: `GET /api/v1/admin/jobs/lookup?idempotency_key=|correlation_id=|<finalize_key>`
   under `adminAuth`, not ownership-scoped, read-only, same projection.
5. **Producer 77**: on any timeout of PREPARE or FINALIZE, call the lookup
   before retrying; the same key returns the existing job, so a lost response
   never becomes a second PREPARE.

### Tests (Master)

- Landed behaviour stays: same key twice → one job; different plan + same key
  → 409; unknown key and cross-client key → identical 404; forwarding without
  a materialized job → found/pending.
- New: lookup by a FINALIZE key returns the job with `phase=FINALIZE`;
  lookup by a CreatorPush plan key resolves too (or is explicitly documented
  as out of scope with a test pinning the 404);
- `blocking_reason` transitions: submit → PREPARE → FINALIZE → queued; a job
  whose assets are ready but without a FINALIZE POST reports
  `awaiting_producer_finalize`; a job in FINALIZE with a missing asset reports
  `finalize_waiting_assets` plus that asset id.
- Query plan test (`EXPLAIN QUERY PLAN`) asserts the lookup uses the new
  index instead of a scan.

### Acceptance

After a lost PREPARE **or** a lost FINALIZE response the Producer recovers the
same job with one read-only call, and `/status` names the blocking reason in
terms of the FINALIZE POST or the specific asset.

---

## R6 — P2 (SG-35): phase timings are log strings, not correlated evidence

### Evidence

- `3f3a4d69` added `pipelineLog("API_V1_JOBS_PREPARE_STAGE stage=… duration_ms=… idem_hash=…")`
  and `logPrepareStage(...)` around plan validation, stock-pool resolution,
  publishing-target resolution, resolver commit, plus decode/submit_core
  totals in `PrepareJob` (`job_prepare_finalize.go:30-60`,
  `job_submit_core.go:162-200`).
- Every line carries `idem_hash` only: no `run_id`, `remote_job_id`,
  `task_id`, `attempt_id`, `plan_sha256`, `worker_id`; there is no
  `master_intake_ms` / `master_asset_admission_ms` split, no worker phases, and
  the values are not stored or exported. Grepping a stalled job across hosts
  still requires correlating free-text logs by timestamp.
- Worker phases are already measured and logged as prose
  (`prefetch_lifecycle.go` → `finalize_ms`, `output_ready_ms`, `warm_ms`,
  `evidence_ms`) but not sent to the Master.

### Complete fix

1. Define one structured record, written to a new table
   `job_phase_timings(job_id, task_id, attempt_id, worker_id, phase,
   duration_ms, outcome, plan_sha256, recorded_at)` (migration 201) with an
   index on `(job_id, recorded_at)`.
2. Master phases to record: `decode`, `plan_validation`,
   `stock_pool_resolution`, `publishing_target_resolution`,
   `asset_admission`, `resolver_commit`, `prefetch_dispatch`, `finalize_wait`,
   `dispatch`. Replace the free-text `logPrepareStage` with a single helper
   that writes the row and emits a Prometheus histogram
   `velox_job_phase_duration_seconds{phase,outcome}` (no job_id in labels) and
   keeps the log line for humans.
3. Worker phases via the existing lifecycle channel: extend the aggregate
   `prefetch_prepared` marker (or a new `phase_timings` message) with
   `prefetch_ms`, `media_probe_ms`, `assembly_ms`, `output_validation_ms`,
   `artifact_upload_ms`, `drive_delivery_ms` (repeated `{name,duration_ms}`
   pair so the proto stays additive), each with the task/attempt identity
   already present on the event.
4. Expose the timings in `GET /api/v1/jobs/:id/status` as
   `phase_timings: [{phase, duration_ms, worker_id, attempt_id, recorded_at}]`
   (bounded, most recent first) so a stalled job answers "which operation is
   it waiting on" in one call.

### Acceptance

For any job, `/status` shows the measured duration of every phase that ran,
with the same `plan_sha256` and `attempt_id` across Master and Worker rows; no
phase is inferred from timestamps.

---

## R7 — P2: verify the real limiter, keep GPU guards out of 51–57

### Evidence

- `pkg/config/config_types.go` carries `max_active_jobs`, `render_slots`,
  `prefetch_slots`, `publisher_slots`, `asset_prewarm_concurrency`;
  `internal/worker/worker_capacity.go:115-167` `capacitySnapshot` is a
  diagnostic view.
- No test in the tree asserts that a saturated limiter enforces exactly the
  configured value (snapshot ≠ enforcement).

### Complete fix

1. Add a concurrency test per limiter: start `N+2` goroutines, assert the
   observed peak of in-flight work equals the configured value and that
   `capacitySnapshot` reports the same number.
2. Publish the effective limits in the worker heartbeat/capability response so
   the operator can compare configured vs effective without SSH.
3. Benchmark on 57 only, 1 → 2 → 3 concurrent assemblies, same base image, and
   record CPU, RSS, NVMe latency/I-O wait, network, cache hit rate,
   validation and publish time. Increase concurrency only if I/O, memory and
   latency stay within budget.
4. Do **not** transfer the Producer-77 Chronon GPU limit to 57: the Worker does
   not run Chronon rendering (packet copy only).

---

## Definitive execution order

| # | Step | Priority | Where |
|---|---|---|---|
| 1 | Read-only check: `/health`, `/ready`, effective version/image digests, `VELOX_PROMOTE_MODE`, `VELOX_CHUNKED_DIRECT_ASSEMBLY` on 51 and 57; v23 status/prefetch/asset-progress/deliveries twice 30–60 s apart | P0 | ops |
| 2 | R1: regenerate `BUILD_INFO.json` for v1.4.90 | P0 | repo |
| 3 | R5 residual: lookup index, FINALIZE-key lookup, `blocking_reason` (read-only additions on top of `98f1cfd7`) | P0 | Master 51 |
| 4 | R3 part 1: read optional audio fields + migration 197 columns (writes only what arrives) | P1 | Master 51 |
| 5 | R4: migration 198/199, no-delete ingest, job-scoped reconcile, cache-hit evidence, `/prefetch` counters (dry-run first) | P1 | Master 51 |
| 6 | R2 + R3 part 2: worker probe level in sidecar, coalescing, audio track count, field propagation | P1 | Worker 57 |
| 7 | R3 part 3: enable mandatory audio constraints after coverage counter shows no zero rows | P1 | Master 51 |
| 8 | R6: structured phase timings | P2 | Master + Worker |
| 9 | R7: limiter tests, heartbeat limits, progressive concurrency benchmark | P2 | Worker 57 |

## Rollback rule

If admission decisions diverge between the metadata probe and the exact probe
(R2 parity test), roll back to the full probe (`ProbeExact` default) rather
than loosening admission. Never edit production SQLite to force job state, and
never remove SHA-256, GOP/keyframe, extradata, frame-count, audio/video stream,
sync or delivery-integrity verification from the worker assembly path.

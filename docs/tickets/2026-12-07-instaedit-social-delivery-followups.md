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

## Remaining issues

### P1 — Reconcile internal delivery state with the actual YouTube result

At the end of the run, 20 of the 56 `post_targets` remained `retrying`, even
though the corresponding videos were already present and private on YouTube.
The provider-side delivery rows also remained in `downloading`; the delivery
read API normalized these to `waiting_thumbnail`. This makes job status
misrepresent the result and risks repeating work against a video that already
exists.

- [ ] Trace state transitions from YouTube upload completion through
  `external_deliveries`, `post_targets`, callback/reconciliation, and the
  Master delivery projection.
- [ ] Reconcile an existing YouTube video ID before retrying an upload or
  returning a retryable failure.
- [ ] Make terminal API status, internal ledger status, and platform evidence
  converge idempotently; preserve the real `platform_media_id` and URL.
- [ ] Add regression coverage for upload-success followed by metadata or
  privacy-update failure, and for callback/reconciliation retries.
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
- [ ] Bound retries for HTTP 429 using `Retry-After` and avoid retrying
  unchanged/empty translations indefinitely.
- [ ] Define whether failed translation falls back to original metadata, and
  persist that decision in delivery status and diagnostics.
- [ ] Add tests for empty, identical, rate-limited, and unavailable-model
  responses.

### P1 — Diagnose YouTube privacy update HTTP 400

Five targets uploaded successfully but their later YouTube privacy update
returned HTTP 400. The live video audit showed the tested videos as private,
but the delivery path must explain the provider rejection and verify the
effective privacy before declaring success.

- [ ] Capture a safely redacted YouTube error reason and request phase for the
  failing update; do not log OAuth tokens or full provider request secrets.
- [ ] Check whether the update request contains fields rejected by YouTube or
  uses a stale video ID/resource shape.
- [ ] Read back the effective privacy after update, and record success only
  when it matches the requested value.
- [ ] Add focused tests for provider HTTP 400 and successful privacy read-back.

### P2 — Keep copyright evidence durable and visible

The live videos endpoint reported `copyright: clear` for all 56 test videos.
The InstaEdit persistence fix for empty copyright-region lists is committed,
but the background copyright-check persistence path was not observed through a
full scheduled checker cycle during this run.

- [ ] Verify a scheduled copyright-check cycle persists `checked_at`, status,
  and empty blocked-region arrays without a database constraint error.
- [ ] Confirm the Master video-inspection response exposes the current
  copyright status and check timestamp per video, with workspace ownership
  enforced.
- [ ] Keep unknown/not-yet-checked distinct from clear; do not infer clear
  solely from a missing row.

### P2 — Expose actionable per-destination progress

- [ ] Show render completion separately from each social destination's
  uploading, retrying, published, or reconnect-required state.
- [ ] Include the published URL/media ID and a safe last-error summary when
  available.
- [ ] Add upload percentage only if the delivery contract provides a
  measured progress value; do not synthesize one.
- [ ] Verify workspace isolation and OAuth reconnection behavior in the UI/API.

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
- No social OAuth credentials or channel names are sent to the rendering
  worker.

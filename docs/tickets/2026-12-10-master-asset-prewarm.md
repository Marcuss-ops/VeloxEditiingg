# Master/Worker asset prewarm — 2026-12-10

## Scope

Master 51 and Worker 57 in `VeloxEditiingg`. The Producer checkout is on a
different computer and is intentionally out of scope here.

## Current implementation

The Master exposes `POST /api/v1/assets/prewarm` and dispatches an
`asset.prewarm.v1` control message to one explicitly selected, connected
worker. The Worker resolves each item through its canonical,
content-addressed cache. For a Drive-backed item, its first read can also
materialize and persist the verified source in the Master asset/blob store.
The operation does not create or mutate a render job, render plan, or overlay
projection. With `certify_video: true` on a video item, it also runs the
existing artifact-free `video.source.certify.v1` executor after resolving the
same bytes and returns the certificate over the existing worker lifecycle
stream. The Master validates and stores that evidence in the same immutable
source-certificate registry used by PREPARE/FINALIZE.

Worker admission uses a two-item pool per request and a global cap of two
active prewarm operations across requests. Speculative downloads run at lower
priority than foreground asset resolution; when a foreground job asks for the
same SHA, the shared content-addressed transfer is promoted and reused. The
pool context follows the worker receive-session lifecycle, with a 20-minute
per-item bound.

Request fields are `request_id`, `worker_id`, and 1–500 assets, each with a
content `sha256`, positive `size_bytes`, `kind`, and either `drive_file_id` or
an HTTPS `source_uri`. Video items may set `certify_video: true`; existing
valid evidence for the current preparation revision is reused and does not
start another certification. Assets are deduplicated by SHA-256 within the
request, with conflicting immutable locators or sizes rejected. The route
uses the M2M `jobs.submit` scope.

Example:

```json
{
  "request_id": "<caller-correlation-id>",
  "worker_id": "host_57_129_132_133",
  "assets": [{
    "sha256": "<64-character-content-sha256>",
    "drive_file_id": "<drive-file-id>",
    "size_bytes": 1887364,
    "kind": "video",
    "mime_type": "video/mp4",
    "certify_video": true
  }]
}
```

HTTP `202` means the control message was accepted by the worker session queue;
it does not confirm that the download or certification finished. Per-asset
completion/failure is returned on the existing worker lifecycle stream and
the Master logs it; successful certification is persisted for later job
reuse. There is not yet a caller-facing request-status/readback endpoint.

## Live verification — 2026-12-10

- Final Master image for code commit `0b1a0356fff8db2c3ec3599178efbae4539d7429`
  was published and signed by workflow `48608859076`; digest
  `ghcr.io/marcuss-ops/velox-server@sha256:4cfe1d744352309716d9725d923152c4e4af0ef4fbf7f68efc8b94ab0628904b`.
  Master-only Cosign verification passed in workflow `48612473999`; canonical
  `deploy-production.sh --check/--apply` completed. Live `/health` reports
  `healthy`, version `1.4.61`, the same commit, and gRPC started on port 9000;
  `/health/ready` reports `ready`.
- Worker `host_57_129_132_133`: `CONNECTED`, `HEALTHY`, active session, 0/4
  jobs, deployed by FleetController operation
  `76a34c22-4122-49f9-9a36-a06f3c3563a4` to digest
  `3e2c0553e8c26247fbfa8bc8a17fb1988ba505c98ce590252bb2c339542b139d`.
  Worker image workflow `48608508570` passed.
- M2M `GET /api/v1/jobs/capabilities`: includes
  `video_source_certification.v1` and `overlay_projection_finalize`.
- Live POST with `certify_video: true` for Drive asset
  `17EBS5K-Un-w2p_6QgiyUzxG7xyT2vNXg` (SHA-256
  `929b3bd1df2b9112a1fbafeddac900a5cf5ae03ebe4fff1323dd14184dd2f3c5`,
  1,887,364 bytes) returned HTTP 202 with one asset queued and
  `certifications_queued: 0`. The Worker reported verified bytes in cache;
  the Master registry already contained the valid certificate at preparation
  revision `video-window-preparer.v2:a5c2dc0848738afbe39d982d785e1f3172a1a393f322dc083ee3fe707c3916a0`.
  This confirms both cache delivery and duplicate-certification suppression.
- Two further requests for video sources without a registered certificate
  returned HTTP 202 with `certifications_queued: 1`. Worker 57 rejected both
  before certification with HTTP 409 from the Master Drive bridge:
  `Drive source content does not match the submitted plan; refresh its asset
  metadata`. No certificate row was written for either SHA. This is the
  intended fail-closed behavior when a Drive object has changed since its
  catalog metadata was recorded; refresh the source identity before expecting
  successful pre-certification.
- Each one-shot M2M `jobs.submit` key was disabled immediately after its
  request. No render job was created.

The canary confirms request dispatch, a verified cache result, existing
certificate reuse, and fail-closed handling of stale Drive metadata. A
successful new certificate receipt still needs a source whose Drive ID, SHA,
and size agree with the current Drive bytes; the Producer must send that
refreshed immutable identity. The canary ran against the first rollout of the
same feature code; the final Master image above was rolled out afterward with
only the generated OpenAPI path ordering normalized.

## Boundary and remaining integration

The Master cannot infer the Producer's fixed media or deterministic stock-pool
selection from a job that has not been submitted. To begin downloads at
preflight, the Producer must call this endpoint as soon as it has the exact
asset IDs, SHA-256 values, and sizes, then continue its normal PREPARE/FINALIZE
flow. This repository does not contain or change that Producer.

The Master and Worker now support pre-PREPARE certification through the
existing executor and certificate registry. A `202` remains an enqueue
acknowledgement; the Producer has no synchronous fail-fast or request-status
projection for this best-effort work. It should proceed with independent
generation and rely on the normal PREPARE/FINALIZE validation if a result is
not ready or the warmup fails.

## Closure

**Master 51 / Worker 57: complete and deployed.** The endpoint, bounded
speculative download path, standalone certification request/result, shared
certificate persistence, OpenAPI contract, targeted tests, signed releases,
and live cache/reuse canary are complete. A mismatched Drive object was
rejected safely and did not create false certificate evidence.

**Handoff outside this repository:** the Producer must call this endpoint
after its preflight and send the current Drive ID, SHA-256, and size. The
new-certificate canary can be repeated after that catalog identity agrees with
the current Drive bytes; the current Master/Worker code has no remaining fix
for the observed `409`.

A caller-facing request-status projection is deferred unless the Producer
needs completion state before normal PREPARE/FINALIZE. Until then `202` means
queued, and the existing lifecycle stream plus certificate registry remain
the operator evidence.

# Master/Worker asset prewarm — 2026-12-10

## Scope

Master 51 and Worker 57 in `VeloxEditiingg`. The Producer checkout is on a
different computer and is intentionally out of scope here.

## Current implementation

The Master already exposes `POST /api/v1/assets/prewarm` and dispatches a
cache-only `asset.prewarm.v1` control message to one explicitly selected,
connected worker. The Worker resolves each item through its canonical,
content-addressed cache. For a Drive-backed item, its first read can also
materialize and persist the verified source in the Master asset/blob store.
The operation does not create or mutate a render job, task, render plan, or
overlay projection.

Request fields are `request_id`, `worker_id`, and 1–500 assets, each with a
content `sha256`, positive `size_bytes`, `kind`, and either `drive_file_id` or
an HTTPS `source_uri`. Assets are deduplicated by SHA-256 within the request.
The route uses the M2M `jobs.submit` scope.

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
    "mime_type": "video/mp4"
  }]
}
```

HTTP `202` means the control message was accepted by the worker session queue;
it does not confirm that the download finished. The Worker logs completion or
failure, but the current API has no request-status/readback endpoint.

## Live verification — 2026-12-10

- Master `/health/ready`: HTTP 200, `ready`.
- Worker `host_57_129_132_133`: `CONNECTED`, `HEALTHY`, active session, 0/4
  jobs, deployed digest
  `15150cdb9658331384cc82571cf9fdbb404596964faff96d33dd3f8104521fee`.
- M2M `GET /api/v1/jobs/capabilities`: includes
  `video_source_certification.v1` and `overlay_projection_finalize`.
- Live cache-only POST for Drive asset
  `17EBS5K-Un-w2p_6QgiyUzxG7xyT2vNXg` (SHA-256
  `929b3bd1df2b9112a1fbafeddac900a5cf5ae03ebe4fff1323dd14184dd2f3c5`,
  1,887,364 bytes) returned HTTP 202 with one asset queued for Worker 57.
- The temporary M2M key used for the smoke was disabled immediately after the
  request (HTTP 200). No render job was created.

The live smoke proves dispatch to a worker session, not cache completion; the
current control protocol has no completion receipt or cache-status query for
prewarm requests.

## Boundary and remaining integration

The Master cannot infer the Producer's fixed media or deterministic stock-pool
selection from a job that has not been submitted. To begin downloads at
preflight, the Producer must call this endpoint as soon as it has the exact
asset IDs, SHA-256 values, and sizes, then continue its normal PREPARE/FINALIZE
flow. This repository does not contain or change that Producer.

Prewarm itself does not start `video.source.certify.v1`. Certification is
planned and persisted with the normal job runtime finalization, which can reuse
the existing immutable source-certificate cache. Starting certification before
PREPARE without creating a render job needs a separate durable, artifact-free
certification request/result path; reusing a cache-only download message for
that purpose would falsely report certification evidence.

## Follow-ups

- [ ] Integrate the preflight call in the Producer repository on its computer;
  send only exact assets whose immutable metadata is known.
- [ ] Add a durable prewarm status receipt keyed by `request_id` if callers
  need to distinguish queued, downloaded, and failed assets.
- [ ] Decide whether pre-PREPARE certification is required. If yes, add a
  dedicated idempotent certification request/result lifecycle on Master and
  Worker; do not make a cache-only response imply certification.

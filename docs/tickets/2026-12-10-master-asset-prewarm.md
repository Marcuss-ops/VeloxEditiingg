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

Worker admission uses a fixed two-item pool per request. Speculative downloads
run at lower priority than foreground asset resolution; when a foreground job
asks for the same SHA, the shared content-addressed transfer is promoted and
reused. The pool context follows the worker receive-session lifecycle, with a
20-minute per-item bound.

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

The live smoke proves dispatch to a worker session for the cache-only request,
not cache completion. The live smoke predates `certify_video` and does not
prove the new certification receipt path in production; that still needs a
canary request and registry verification.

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

## Follow-ups

- [ ] Integrate the preflight call in the Producer repository on its computer;
  send only exact assets whose immutable metadata is known.
- [ ] Add a caller-facing prewarm status read model keyed by `request_id` only
  if Producer integration needs to distinguish queued, downloaded, failed,
  and certified assets before the regular handoff.
- [ ] Canary the `certify_video` path on Worker 57 and verify the resulting
  SHA/revision entry in the Master certificate registry before broad use.

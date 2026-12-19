# 06 — Garlasco 01 regression canary

Priority: P0 release gate

Status: PASS with one non-blocking asset-reference telemetry follow-up (ticket 04), 2026-12-19 UTC.

## Preconditions

Tickets 01–03 are deployed. Use the already rendered 87 segments; do not rerender valid segment outputs.

## Verify

- No `asset_not_registered` failure.
- Final audio is admitted through worker-verified identity and media metadata.
- FINALIZE materializes and the required asset manifest reconciles.
- `job_asset_refs` maps required assets to transfers/cache hits.
- Assembly completes on Worker 57.
- Output media probe confirms expected audio/video streams and timeline synchronization.
- Delivery to Drive succeeds and output receipt matches the delivered SHA.

Capture job/task IDs, manifest hash, identity evidence, transfer references, assembly result, media probe, and delivery receipt in the deployment record.

## Result

- Job: `job_12bcee1f86944f84`; task: `3885fa40-51bb-4aaa-a9c2-ecbe6f16f36a`; recovery attempt v11: `18b02244-aa91-4e0c-bbf6-b3e37d8e51d2`.
- Required manifest: 165 assets, SHA-256 `5392e9d70beab893a10612a1ba2cef3f788f6621e4b0aded3eeb3e68cb85a0fb`; 305 `job_asset_refs` rows. Worker report recorded 165 cache hits and zero segment re-renders/downloads.
- Job and task reached `SUCCEEDED`. Worker output SHA-256: `3b07e1ac2f0b87aec6fa43a651d77b7ed9f7176fc162dab0b1a9f58d4260fb08`; size 527,612,223 bytes.
- Verified output metadata: MP4, 1920×1080, H.264, 24/1 fps, 55,260 frames; video duration 2,302.499870 s and audio duration 2,302.477 s (22.87 ms difference, less than one frame).
- Master artifact reached `READY`; artifact upload and Drive delivery both reached `COMPLETED` / `SUCCEEDED`. Drive file ID: `1VLqhfyb4xGPnF8-kjKMvz2CEub3PWzeS`; delivered SHA matches the verified artifact SHA.
- No `asset_not_registered` error occurred on the successful attempt.
- Reference reconciliation caveat: one required historical fragment has a matching fresh worker identity and was included in the 165 aggregate cache hits, but lacks an explicit `job_asset_refs` row. This is tracked in ticket 04; it does not block the assembled output or delivery.

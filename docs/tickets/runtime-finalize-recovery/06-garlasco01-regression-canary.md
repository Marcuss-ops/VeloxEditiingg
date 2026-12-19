# 06 — Garlasco 01 regression canary

Priority: P0 release gate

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

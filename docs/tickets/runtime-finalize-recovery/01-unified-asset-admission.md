# 01 — Unified asset admission

Priority: P0 · Master 51

## Current defect

`assets.AssetService.AdmissionPreflight` reports `asset_not_registered` when the Master-owned `assets` table has no row. Worker-owned verified content is recorded separately in `asset_identity_catalog`; certified video has its own immutable certificate store. The FINALIZE validator currently treats only the first and video certificate paths as admitted.

## Required change

Implement one admission service for compiled-plan assets. It must return `READY_LOCAL`, `READY_EXTERNAL`, `READY_WORKER`, `PENDING_VERIFICATION`, or `REJECTED` and bind each result to asset ID/revision, SHA-256, byte size, kind, and verified metadata. Preserve local blob integrity checks and external source validation. Do not special-case roles such as `final_audio`.

## Acceptance

- Local registry plus intact blob admits as `READY_LOCAL`.
- Valid external source admits as `READY_EXTERNAL`.
- Worker identity plus verified media metadata admits as `READY_WORKER`.
- Missing but actively acquiring evidence is `PENDING_VERIFICATION`.
- SHA/size conflict, corrupt bytes, unsupported format, or invalid media is `REJECTED`.
- No route treats catalog identity alone as proof of audio duration or decodability.

# 02 — Worker verified media metadata

Priority: P0 · Master 51 + Worker 57

Status: partially deployed. Migration 193 stores revision, kind, duration, media metadata, verification state, and status. Worker prefetch evidence carries format, codecs, duration, dimensions, and audio/video presence. Sample rate and channel count are not yet part of the persisted worker evidence contract.

## Required change

Extend the worker identity evidence compatibly with `asset_revision`, `kind`, `duration_us`, `media_metadata_verified`, container/codec, audio stream count, sample rate/channels, verification timestamp, worker ID, and verification status. Keep content identity immutable and model worker availability separately. Update/upsert must reject stale revisions and preserve an audit trail or monotonic verification generation.

For final audio, metadata must come from probing the bytes after the worker verifies SHA and size. Producer-declared duration is not evidence. Verify a usable audio stream and compatibility with final timeline bounds. Images require a successful format/decode validation.

## Acceptance

- A migration upgrades existing catalogs without invalidating old rows; old rows lacking media facts remain identity-only.
- Event/protobuf evolution is backward compatible; older workers cannot accidentally assert media verification.
- SHA, byte size, asset revision, media facts, worker identity, and status are persisted atomically.
- Tests cover malformed media, absent audio stream, stale revision, and duration mismatch.

## Remaining work

Add sample rate and channel count to worker probe evidence and persist them atomically with the existing media metadata. Preserve the current rule that SHA/size identity without verified media facts cannot admit audio or images. The Garlasco canary's output probe confirmed a verified audio stream and timeline alignment; it does not close this schema gap.

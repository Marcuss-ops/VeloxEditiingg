# 02 — Worker verified media metadata

Priority: P0 · Master 51 + Worker 57

Status: closed (v1.4.93, 2026-12-21). Migration 193 stores revision, kind, duration, media metadata, verification state, and status; migration 197 adds the audio columns; worker proto fields 37 (`media_audio_sample_rate_hz`), 38 (`media_audio_channels`) and 39 (`media_audio_track_count`) carry the measured audio facts.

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

## Resolution (2026-12-21)

- **Worker → Master contract**: `worker_events.proto` fields 37–39; `prefetch_lifecycle.go` and the prewarm path populate them from the probe; `prefetch_prepared` keeps per-asset evidence off the hot path.
- **Persistence**: migration `197_asset_identity_audio_facts.sql` (additive, legacy-safe: old rows stay `IDENTITY_ONLY` with `0` = unknown, which is never assumed to be 48 kHz stereo); `RecordWorkerAssetMediaEvidence` writes `audio_sample_rate_hz`, `audio_channels`, `audio_track_count` atomically with SHA/size/revision and derives `verification_status` exclusively from the probe outcome (SG-42 invariant: a late `IDENTITY_ONLY` never downgrades `MEDIA_VERIFIED`).
- **Admission** (`internal/assets/admission_preflight.go`): audio kinds require media verified + matching kind + duration > 0 + measured sample rate > 0 + measured channels > 0. Profile mismatch against `final_audio.sample_rate_hz` / `.channels` (read from the compiled plan, never hard-coded) → `REJECTED audio_profile_incompatible`. Unverified media → `PENDING_VERIFICATION worker_media_metadata_unverified`; verified media with unknown rate/channels → `PENDING_VERIFICATION worker_audio_facts_missing` (targeted verification). Measured multi-track (>1) without a plan track selection → `REJECTED audio_track_ambiguous`; `0` (unknown, legacy evidence) is treated as unknown, not ambiguity (`audioTrackAdmissible`). `AudioTrackSelected` is the plumbing for a future plan track index — the current contract names no track, so it stays false.
- **Recovery parity**: `recoveryNonVideoAssetVerified` accepts `audio_track_count <= 1` (unknown or single) and keeps the rate/channel/profile comparison, so normal admission and recovery agree on every fixture.
- **Tests**: `internal/assets/preflight_test.go` (missing facts → PENDING, 48000/2 → READY, 44100 → REJECTED `audio_profile_incompatible`, 48000/2 → READY, multi-track → REJECTED `audio_track_ambiguous`, selected → READY, tracks 0 → READY, rate/channels 0 → PENDING) and `internal/store/store_assets_verified_test.go` (persisted facts + `IDENTITY_ONLY` when unknown).

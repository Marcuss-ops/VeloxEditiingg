ALTER TABLE asset_identity_catalog ADD COLUMN audio_sample_rate_hz INTEGER NOT NULL DEFAULT 0 CHECK(audio_sample_rate_hz >= 0);
ALTER TABLE asset_identity_catalog ADD COLUMN audio_channels INTEGER NOT NULL DEFAULT 0 CHECK(audio_channels >= 0);
ALTER TABLE asset_identity_catalog ADD COLUMN audio_track_count INTEGER NOT NULL DEFAULT 0 CHECK(audio_track_count >= 0);

UPDATE asset_identity_catalog SET
    audio_sample_rate_hz = COALESCE(CAST(json_extract(media_metadata_json, '$.audio_sample_rate_hz') AS INTEGER), 0),
    audio_channels = COALESCE(CAST(json_extract(media_metadata_json, '$.audio_channels') AS INTEGER), 0),
    audio_track_count = COALESCE(CAST(json_extract(media_metadata_json, '$.audio_track_count') AS INTEGER), 0);

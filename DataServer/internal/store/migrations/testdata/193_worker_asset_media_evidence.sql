ALTER TABLE asset_identity_catalog ADD COLUMN asset_revision TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_identity_catalog ADD COLUMN kind TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_identity_catalog ADD COLUMN duration_us INTEGER NOT NULL DEFAULT 0 CHECK(duration_us >= 0);
ALTER TABLE asset_identity_catalog ADD COLUMN media_metadata_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE asset_identity_catalog ADD COLUMN media_metadata_verified INTEGER NOT NULL DEFAULT 0 CHECK(media_metadata_verified IN (0,1));
ALTER TABLE asset_identity_catalog ADD COLUMN verification_status TEXT NOT NULL DEFAULT 'IDENTITY_ONLY';

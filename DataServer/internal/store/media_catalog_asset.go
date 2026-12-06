package store

import (
	"context"
	"database/sql"
	"fmt"
)

// MediaCatalogAsset is the read-only projection used by the M2M catalogue.
type MediaCatalogAsset struct {
	ID, Kind, Status, SHA256, MIMEType      string
	Provider, StorageKey, CreatedAt, Source string
	SizeBytes, DurationMS                   int64
}

const mediaCatalogSelect = `
	SELECT a.asset_id, a.kind, a.status, COALESCE(a.sha256,''), COALESCE(a.mime_type,''),
	       COALESCE(a.size_bytes,0), COALESCE(a.storage_provider,''), COALESCE(a.storage_key,''),
	       COALESCE(a.created_at,''), COALESCE(m.duration_ms,0),
	       COALESCE((SELECT s.source_type FROM asset_sources s
	                  WHERE s.asset_id=a.asset_id ORDER BY s.created_at LIMIT 1),'')
	  FROM assets a LEFT JOIN asset_media_metadata m ON m.asset_id=a.asset_id`

type mediaCatalogScanner interface{ Scan(dest ...any) error }

func scanMediaCatalogAsset(row mediaCatalogScanner) (MediaCatalogAsset, error) {
	var asset MediaCatalogAsset
	err := row.Scan(&asset.ID, &asset.Kind, &asset.Status, &asset.SHA256,
		&asset.MIMEType, &asset.SizeBytes, &asset.Provider, &asset.StorageKey,
		&asset.CreatedAt, &asset.DurationMS, &asset.Source)
	return asset, err
}

func (s *SQLiteStore) GetMediaCatalogAsset(ctx context.Context, assetID string) (*MediaCatalogAsset, error) {
	row := s.db.QueryRowContext(ctx, mediaCatalogSelect+`
		 WHERE a.asset_id=? AND a.deleted_at IS NULL
		   AND NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload')`, assetID)
	asset, err := scanMediaCatalogAsset(row)
	if err != nil {
		return nil, fmt.Errorf("media catalogue asset %s: %w", assetID, err)
	}
	return &asset, nil
}

type MediaCatalogStorage struct {
	Provider, StorageKey, MIMEType, SHA256 string
}

func (s *SQLiteStore) GetMediaCatalogStorage(ctx context.Context, assetID string) (*MediaCatalogStorage, error) {
	var storage MediaCatalogStorage
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(storage_provider,''), COALESCE(storage_key,''),
		       COALESCE(mime_type,''), COALESCE(sha256,'')
		  FROM assets a WHERE asset_id=? AND deleted_at IS NULL
		   AND NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload')`, assetID).
		Scan(&storage.Provider, &storage.StorageKey, &storage.MIMEType, &storage.SHA256)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, err
		}
		return nil, fmt.Errorf("media catalogue storage %s: %w", assetID, err)
	}
	return &storage, nil
}

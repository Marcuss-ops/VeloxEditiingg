package store

import (
	"context"
	"fmt"
	"strings"
)

type MediaCatalogFilter struct {
	Source, Provider, MediaType, LifecycleState, AssetState, Search string
	IndexState, HasEmbedding, HasSpeech, HasDriveFile               bool
}

func mediaCatalogWhere(filter MediaCatalogFilter) (string, []any) {
	clauses := []string{"a.deleted_at IS NULL", `NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload')`}
	args := []any{}
	add := func(clause string, values ...any) {
		clauses = append(clauses, clause)
		args = append(args, values...)
	}
	if filter.Source != "" {
		add(`EXISTS (SELECT 1 FROM asset_sources s WHERE s.asset_id=a.asset_id AND s.source_type=?)`, filter.Source)
	}
	if filter.Provider != "" {
		add(`a.storage_provider=?`, filter.Provider)
	}
	if filter.MediaType != "" {
		add(`a.kind=?`, filter.MediaType)
	}
	if filter.LifecycleState != "" {
		add(`a.status=?`, filter.LifecycleState)
	}
	if filter.AssetState != "" {
		add(`a.status=?`, filter.AssetState)
	}
	if filter.IndexState || filter.HasEmbedding || filter.HasSpeech {
		add(`1=0`)
	}
	if filter.HasDriveFile {
		add(`EXISTS (SELECT 1 FROM asset_sources s WHERE s.asset_id=a.asset_id AND s.source_type LIKE '%drive%')`)
	}
	if filter.Search != "" {
		like := "%" + filter.Search + "%"
		add(`(a.asset_id LIKE ? OR a.sha256 LIKE ? OR a.metadata_json LIKE ? OR
			EXISTS (SELECT 1 FROM asset_sources s WHERE s.asset_id=a.asset_id
			AND (s.source_reference LIKE ? OR s.metadata_json LIKE ?)))`,
			like, like, like, like, like)
	}
	return " WHERE " + strings.Join(clauses, " AND "), args
}

func (s *SQLiteStore) ListMediaCatalogAssets(ctx context.Context, filter MediaCatalogFilter, limit, offset int) ([]MediaCatalogAsset, int64, error) {
	where, args := mediaCatalogWhere(filter)
	var total int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM assets a`+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("media catalogue count: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, mediaCatalogSelect+where+`
		 ORDER BY a.created_at DESC LIMIT ? OFFSET ?`, append(args, limit, offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("media catalogue list: %w", err)
	}
	defer rows.Close()
	assets := []MediaCatalogAsset{}
	for rows.Next() {
		asset, err := scanMediaCatalogAsset(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("media catalogue list scan: %w", err)
		}
		assets = append(assets, asset)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("media catalogue list rows: %w", err)
	}
	return assets, total, nil
}

func (s *SQLiteStore) SearchMediaCatalogAssets(ctx context.Context, query string, limit int) ([]MediaCatalogAsset, error) {
	where, args := mediaCatalogWhere(MediaCatalogFilter{Search: query})
	rows, err := s.db.QueryContext(ctx, mediaCatalogSelect+where+`
		 ORDER BY a.created_at DESC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("media catalogue search: %w", err)
	}
	defer rows.Close()
	assets := []MediaCatalogAsset{}
	for rows.Next() {
		asset, err := scanMediaCatalogAsset(rows)
		if err != nil {
			return nil, fmt.Errorf("media catalogue search scan: %w", err)
		}
		assets = append(assets, asset)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("media catalogue search rows: %w", err)
	}
	return assets, nil
}

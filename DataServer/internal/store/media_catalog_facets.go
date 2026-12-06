package store

import (
	"context"
	"fmt"
)

// MediaFacet is a read-only catalogue dimension exposed to M2M clients.
type MediaFacet struct {
	Code  string `json:"code"`
	Label string `json:"label"`
	Count int64  `json:"count"`
}

// MediaCatalogFacets owns the asset catalogue's grouped SQL reads.
func (s *SQLiteStore) MediaCatalogFacets(ctx context.Context) (map[string][]MediaFacet, error) {
	queries := []struct {
		name string
		sql  string
	}{
		{"sources", `SELECT COALESCE(NULLIF(s.source_type,''),'unknown'), COUNT(DISTINCT s.asset_id)
			FROM asset_sources s JOIN assets a ON a.asset_id=s.asset_id
			WHERE a.deleted_at IS NULL AND s.source_type!='direct_social_upload' GROUP BY 1 ORDER BY 2 DESC`},
		{"providers", `SELECT COALESCE(NULLIF(storage_provider,''),'unknown'), COUNT(*)
			FROM assets a WHERE deleted_at IS NULL AND NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload') GROUP BY 1 ORDER BY 2 DESC`},
		{"media_types", `SELECT COALESCE(NULLIF(kind,''),'unknown'), COUNT(*)
			FROM assets a WHERE deleted_at IS NULL AND NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload') GROUP BY 1 ORDER BY 2 DESC`},
		{"lifecycle_states", `SELECT COALESCE(NULLIF(status,''),'unknown'), COUNT(*)
			FROM assets a WHERE deleted_at IS NULL AND NOT EXISTS (SELECT 1 FROM asset_sources private_s WHERE private_s.asset_id=a.asset_id AND private_s.source_type='direct_social_upload') GROUP BY 1 ORDER BY 2 DESC`},
	}
	result := make(map[string][]MediaFacet, len(queries)+2)
	for _, query := range queries {
		rows, err := s.db.QueryContext(ctx, query.sql)
		if err != nil {
			return nil, fmt.Errorf("media facets %s: %w", query.name, err)
		}
		facets := []MediaFacet{}
		for rows.Next() {
			var facet MediaFacet
			if err := rows.Scan(&facet.Code, &facet.Count); err != nil {
				rows.Close()
				return nil, fmt.Errorf("media facets %s scan: %w", query.name, err)
			}
			facet.Label = facet.Code
			facets = append(facets, facet)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("media facets %s rows: %w", query.name, err)
		}
		rows.Close()
		result[query.name] = facets
	}
	result["asset_states"] = result["lifecycle_states"]
	result["index_states"] = []MediaFacet{}
	return result, nil
}

package pipeline

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestMediaFacets_FailsClosedWhenCatalogueQueryFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	defer db.Close()
	h := &Handlers{store: db}
	router := gin.New()
	router.GET("/facets", h.MediaFacets())

	status, body := requestJSON(t, router, http.MethodGet, "/facets")
	if status != http.StatusOK || body["ok"] != true {
		t.Fatalf("initial facets: status=%d body=%v", status, body)
	}
	if _, err := db.DB().Exec(`DROP TABLE asset_sources`); err != nil {
		t.Fatalf("remove source table: %v", err)
	}
	status, body = requestJSON(t, router, http.MethodGet, "/facets")
	if status != http.StatusInternalServerError || body["error"] != "media_query_failed" {
		t.Fatalf("failed catalogue read: status=%d body=%v", status, body)
	}
}

func TestMediaListAndSearch_FailOnCatalogueError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	defer db.Close()
	h := &Handlers{store: db}
	router := gin.New()
	router.GET("/assets", h.MediaAssets())
	router.POST("/search", h.MediaSearch())

	search := func() (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/search", strings.NewReader(`{"query":"clip"}`))
		writer := httptest.NewRecorder()
		router.ServeHTTP(writer, req)
		var body map[string]any
		if err := json.Unmarshal(writer.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode search: %v", err)
		}
		return writer.Code, body
	}
	if status, body := requestJSON(t, router, http.MethodGet, "/assets"); status != http.StatusOK || body["ok"] != true {
		t.Fatalf("initial list: status=%d body=%v", status, body)
	}
	if status, body := search(); status != http.StatusOK || body["ok"] != true {
		t.Fatalf("initial search: status=%d body=%v", status, body)
	}
	if _, err := db.DB().Exec(`DROP TABLE assets`); err != nil {
		t.Fatalf("remove assets table: %v", err)
	}
	if status, body := requestJSON(t, router, http.MethodGet, "/assets"); status != http.StatusInternalServerError || body["error"] != "media_query_failed" {
		t.Fatalf("failed list: status=%d body=%v", status, body)
	}
	if status, body := search(); status != http.StatusInternalServerError || body["error"] != "media_query_failed" {
		t.Fatalf("failed search: status=%d body=%v", status, body)
	}
}

func TestMediaListAndSearch_PreserveFiltersAndPagination(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	defer db.Close()
	for _, asset := range []struct{ id, provider, created string }{
		{"clip-a", "local", "2026-11-30T12:00:00Z"},
		{"clip-b", "drive", "2026-11-30T11:00:00Z"},
	} {
		if _, err := db.DB().Exec(`INSERT INTO assets
			(asset_id,kind,status,sha256,mime_type,size_bytes,storage_provider,storage_key,created_at)
			VALUES (?, 'video', 'READY', ?, 'video/mp4', 42, ?, ?, ?)`,
			asset.id, "sha-"+asset.id, asset.provider, "key-"+asset.id, asset.created); err != nil {
			t.Fatalf("seed %s: %v", asset.id, err)
		}
	}
	if _, err := db.DB().Exec(`INSERT INTO asset_sources
		(source_id,asset_id,source_type,source_reference,created_at)
		VALUES ('source-a','clip-a','upload','upload-a','2026-11-30T12:00:00Z'),
		       ('source-b','clip-b','google_drive','drive-b','2026-11-30T11:00:00Z')`); err != nil {
		t.Fatalf("seed sources: %v", err)
	}
	h := &Handlers{store: db}
	router := gin.New()
	router.GET("/assets", h.MediaAssets())
	router.POST("/search", h.MediaSearch())

	status, body := requestJSON(t, router, http.MethodGet, "/assets?source=google_drive&provider=drive")
	if status != http.StatusOK || body["total"] != float64(1) || body["items"].([]any)[0].(map[string]any)["id"] != "clip-b" {
		t.Fatalf("filtered list: status=%d body=%v", status, body)
	}
	status, body = requestJSON(t, router, http.MethodGet, "/assets?limit=1")
	if status != http.StatusOK || body["total"] != float64(2) || body["next_cursor"] != "1" || body["items"].([]any)[0].(map[string]any)["id"] != "clip-a" {
		t.Fatalf("first page: status=%d body=%v", status, body)
	}
	status, body = requestJSON(t, router, http.MethodGet, "/assets?limit=1&cursor=1")
	if status != http.StatusOK || body["items"].([]any)[0].(map[string]any)["id"] != "clip-b" {
		t.Fatalf("second page: status=%d body=%v", status, body)
	}
	req := httptest.NewRequest(http.MethodPost, "/search", strings.NewReader(`{"query":"clip-b"}`))
	writer := httptest.NewRecorder()
	router.ServeHTTP(writer, req)
	if err := json.Unmarshal(writer.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode search: %v", err)
	}
	if writer.Code != http.StatusOK || body["total"] != float64(1) || body["items"].([]any)[0].(map[string]any)["id"] != "clip-b" {
		t.Fatalf("search: status=%d body=%v", writer.Code, body)
	}
}

func TestMediaAssetRead_DistinguishesMissingAssetFromStoreFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	defer db.Close()
	h := &Handlers{store: db}
	router := gin.New()
	router.GET("/assets/:asset_id", h.MediaAsset())
	router.GET("/assets/:asset_id/download", h.MediaAssetDownload())

	for _, path := range []string{"/assets/missing", "/assets/missing/download"} {
		status, body := requestJSON(t, router, http.MethodGet, path)
		if status != http.StatusNotFound || body["error"] != "asset_not_found" {
			t.Fatalf("missing %s: status=%d body=%v", path, status, body)
		}
	}
	if _, err := db.DB().Exec(`DROP TABLE assets`); err != nil {
		t.Fatalf("remove assets table: %v", err)
	}
	for _, path := range []string{"/assets/missing", "/assets/missing/download"} {
		status, body := requestJSON(t, router, http.MethodGet, path)
		if status != http.StatusInternalServerError || body["error"] != "media_query_failed" {
			t.Fatalf("failed read %s: status=%d body=%v", path, status, body)
		}
	}
}

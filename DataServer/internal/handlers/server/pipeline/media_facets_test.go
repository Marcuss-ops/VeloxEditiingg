package pipeline

import (
	"net/http"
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

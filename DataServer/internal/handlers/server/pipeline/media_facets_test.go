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

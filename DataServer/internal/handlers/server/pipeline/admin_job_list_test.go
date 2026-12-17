package pipeline

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
)

func TestAdminJobListFiltersAndPaginates(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := store.NewSQLiteStore(t.TempDir() + "/jobs.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, row := range [][3]string{{"job-a", "FAILED", `{"secret":"secret-request"}`}, {"job-b", "SUCCEEDED", `{"secret":"secret-request"}`}, {"job-c", "FAILED", `{"secret":"secret-request"}`}} {
		if _, err := db.DB().Exec(`INSERT INTO jobs (job_id, status, request_json, migrated_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`, row[0], row[1], row[2], "2026-12-17T00:00:00Z", "2026-12-17T00:00:00Z", "2026-12-17T00:00:00Z"); err != nil {
			t.Fatalf("seed job %s: %v", row[0], err)
		}
	}
	if _, err := db.ListAdminJobsPage(t.Context(), []string{"FAILED"}, 2, 0); err != nil {
		t.Fatalf("store page: %v", err)
	}
	router := gin.New()
	router.GET("/api/v1/admin/jobs", (&Handlers{store: db}).AdminJobList())
	request := httptest.NewRequest("GET", "/api/v1/admin/jobs?status=failed&limit=1&offset=0", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != 200 {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if got := response.Body.String(); !strings.Contains(got, `"has_more":true`) || !strings.Contains(got, `"job_id":"job-c"`) || strings.Contains(got, "secret-request") {
		t.Fatalf("unexpected paginated projection: %s", got)
	}
}

func TestAdminJobListRejectsInvalidFilters(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.GET("/api/v1/admin/jobs", (&Handlers{}).AdminJobList())
	for _, path := range []string{"/api/v1/admin/jobs?limit=101", "/api/v1/admin/jobs?status=surprise"} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
		if response.Code != 400 && response.Code != 503 {
			t.Fatalf("%s status=%d body=%s", path, response.Code, response.Body.String())
		}
	}
}

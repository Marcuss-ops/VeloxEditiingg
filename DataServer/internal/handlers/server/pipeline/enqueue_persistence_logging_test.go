package pipeline

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"
)

func TestLogM2MPollEnrichmentFailureUsesBoundedJobIdentity(t *testing.T) {
	const jobID = "customer-sensitive-job-identifier"
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })

	logM2MPollEnrichmentFailure("artifact", jobID, errors.New("sqlite busy"))

	got := output.String()
	if !strings.Contains(got, "M2M_POLL_ENRICHMENT_DEGRADED field=artifact") {
		t.Fatalf("log = %q, want degradation event and field", got)
	}
	if !strings.Contains(got, "job_hash="+logHashShort(jobID)) {
		t.Fatalf("log = %q, want bounded job hash", got)
	}
	if strings.Contains(got, jobID) {
		t.Fatalf("log exposed raw job identifier: %q", got)
	}
	if !strings.Contains(got, "err=sqlite busy") {
		t.Fatalf("log = %q, want the underlying failure", got)
	}
}

func TestGetSubmittedJobLogsOptionalEnrichmentStoreFailures(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, table := range []string{"artifacts", "task_attempts"} {
		t.Run(table, func(t *testing.T) {
			db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			const jobID = "job-enrichment-degradation"
			if _, err := db.Forwarding().InsertCreatorForwarding(context.Background(), &forwardingcontract.CreatorForwarding{
				ForwardingID: "cf-enrichment-degradation", ExternalClientID: "client-owner",
				SourceProvider: ExternalAPISourceProvider, SourceJobID: "idem-enrichment-degradation",
				TargetExecutorID: JobSubmitTargetExecutorID, TargetJobID: jobID,
				Status: string(forwardingcontract.CFStatusForwarded),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.DB().ExecContext(context.Background(), "DROP TABLE "+table); err != nil {
				t.Fatal(err)
			}

			var output bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&output)
			t.Cleanup(func() { log.SetOutput(previous) })

			h := &Handlers{store: db}
			r := gin.New()
			r.GET("/api/v1/jobs/:id", func(c *gin.Context) {
				c.Set(m2mCtxKeyClientID, "client-owner")
				h.GetSubmittedJob()(c)
			})
			response := httptest.NewRecorder()
			r.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID, nil))
			if response.Code != http.StatusOK {
				t.Fatalf("status=%d body=%q, want best-effort 200", response.Code, response.Body.String())
			}
			field := "artifact"
			if table == "task_attempts" {
				field = "attempt"
			}
			if got := output.String(); !strings.Contains(got, "M2M_POLL_ENRICHMENT_DEGRADED field="+field) {
				t.Fatalf("log=%q, want degraded %s enrichment", got, field)
			}
		})
	}
}

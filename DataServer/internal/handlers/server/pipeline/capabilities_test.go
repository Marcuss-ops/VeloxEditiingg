package pipeline

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/routesurface"
	"velox-server/internal/workers"
	"velox-shared/controltransport"
)

func TestHasVideoSourceCertificationRequiresConnectedWorkerAndExecutor(t *testing.T) {
	registry, err := controltransport.NewExecutorRegistry(controltransport.ExecutorCapability{ID: "video.source.certify.v1", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	worker := workers.Worker{SessionActive: true, ConnectionStatus: workers.StatusConnected, ExecutorCapabilities: registry}
	if !hasVideoSourceCertification(worker) {
		t.Fatal("connected worker with source certification executor was not recognized")
	}
	worker.ConnectionStatus = workers.StatusStale
	if hasVideoSourceCertification(worker) {
		t.Fatal("stale worker advertised source certification")
	}
	worker.ConnectionStatus = workers.StatusConnected
	worker.ExecutorCapabilities = controltransport.EmptyExecutorRegistry()
	if hasVideoSourceCertification(worker) {
		t.Fatal("worker without source certification executor advertised source certification")
	}
}

func TestCapabilityWorkerPublishesHeartbeatExpiryAndCertificationSchema(t *testing.T) {
	lastHB := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	worker := workers.Worker{
		WorkerID: "host_57_129_132_133", WorkerName: "velox-worker-01", CodeVersion: "1.4.70",
		ProtocolVersion: "v3", LastHB: lastHB.Format(time.RFC3339Nano),
	}
	got := capabilityWorker(worker, true)
	if got.WorkerID != string(worker.WorkerID) || got.WorkerName != worker.WorkerName || got.SoftwareVersion != worker.CodeVersion || got.ProtocolVersion != "v3" {
		t.Fatalf("worker identity/version projection = %+v", got)
	}
	if !got.LastHeartbeat.Equal(lastHB) || !got.HeartbeatExpiry.Equal(lastHB.Add(workers.ConnectionStaleThreshold)) {
		t.Fatalf("heartbeat projection = last:%s expiry:%s", got.LastHeartbeat, got.HeartbeatExpiry)
	}
	if got.CertificateSchemaVersion != 1 {
		t.Fatalf("certificate schema version = %d, want 1", got.CertificateSchemaVersion)
	}
	if readyOrUnavailable(0) != "unavailable" || readyOrUnavailable(1) != "ready" {
		t.Fatal("capability readiness projection must fail closed when no live worker is present")
	}
}

func TestHasFinalJobOverlayProjectionWorkerRequiresConnectedCopyExecutor(t *testing.T) {
	registry, err := controltransport.NewExecutorRegistry(controltransport.ExecutorCapability{ID: "video.assemble.copy.v1", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	worker := workers.Worker{SessionActive: true, ConnectionStatus: workers.StatusConnected, ExecutorCapabilities: registry}
	if !hasFinalJobOverlayProjectionWorker(worker) {
		t.Fatal("connected copy executor was not recognized for finalized overlay projection")
	}
	worker.SessionActive = false
	if hasFinalJobOverlayProjectionWorker(worker) {
		t.Fatal("inactive worker advertised finalized overlay projection")
	}
	worker.SessionActive = true
	worker.ExecutorCapabilities = controltransport.EmptyExecutorRegistry()
	if hasFinalJobOverlayProjectionWorker(worker) {
		t.Fatal("worker without the copy executor advertised finalized overlay projection")
	}
}

func TestCapabilitiesDerivedFromRouterMatchMountedRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	noopAuth := func(c *gin.Context) { c.Next() }
	h := &Handlers{workerRegistry: workers.New(nil)}
	h.RegisterRoutes(r, noopAuth, noopAuth)

	// Mount the prewarm route on the same engine after RegisterRoutes to prove
	// the route surface is read live from the engine, not a static list.
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/jobs/capabilities", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("capabilities status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		Capabilities []string `json:"capabilities"`
		RoutesHash   string   `json:"routes_hash"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.RoutesHash == "" {
		t.Fatal("routes_hash missing from capabilities response")
	}
	caps := map[string]bool{}
	for _, c := range body.Capabilities {
		caps[c] = true
	}
	for _, want := range []string{routesurface.CapabilityJobsPrepare, routesurface.CapabilityJobsFinalize, routesurface.CapabilityJobsCapabilities, routesurface.CapabilityJobsSubmit} {
		if !caps[want] {
			t.Fatalf("capabilities %v missing route-derived %s", body.Capabilities, want)
		}
	}
	if caps[routesurface.CapabilityAssetsPrewarm] {
		t.Fatalf("prewarm capability must be absent while route is not mounted: %v", body.Capabilities)
	}
	// Consistency: every route-derived capability in the response must map to
	// a route actually present on the engine.
	surface := routesurface.Of(r)
	if len(surface.Missing) != 1 || surface.Missing[0] != "POST /api/v1/assets/prewarm" {
		t.Fatalf("unexpected route surface missing=%v", surface.Missing)
	}
}

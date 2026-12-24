package routesurface

import (
	"testing"

	"github.com/gin-gonic/gin"
)

func TestOfDerivesCapabilitiesFromMountedRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/api/v1/jobs/pre", func(c *gin.Context) {})
	r.POST("/api/v1/jobs/:id/finalize", func(c *gin.Context) {})

	surface := Of(r)
	if surface.Hash == "" {
		t.Fatal("routes_hash must be populated")
	}
	if len(surface.Missing) != 1 || surface.Missing[0] != "POST /api/v1/assets/prewarm" {
		t.Fatalf("missing = %v, want prewarm only", surface.Missing)
	}
	caps := map[string]bool{}
	for _, c := range surface.Capabilities {
		caps[c] = true
	}
	if !caps[CapabilityJobsPrepare] || !caps[CapabilityJobsFinalize] {
		t.Fatalf("capabilities = %v, want prepare+finalize derived from routes", surface.Capabilities)
	}
	if caps[CapabilityAssetsPrewarm] {
		t.Fatalf("prewarm capability advertised without mounted route: %v", surface.Capabilities)
	}

	r.POST("/api/v1/assets/prewarm", func(c *gin.Context) {})
	full := Of(r)
	if len(full.Missing) != 0 {
		t.Fatalf("missing after mounting prewarm = %v", full.Missing)
	}
	if full.Hash == surface.Hash {
		t.Fatal("routes_hash must change when the route table changes")
	}
}

func TestHashIsStableForSameRouteTable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	build := func() *gin.Engine {
		r := gin.New()
		r.GET("/b", func(c *gin.Context) {})
		r.GET("/a", func(c *gin.Context) {})
		return r
	}
	if Of(build()).Hash != Of(build()).Hash {
		t.Fatal("routes_hash must be deterministic for the same route table")
	}
}

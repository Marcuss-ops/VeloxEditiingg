// Package routesurface derives the observable HTTP surface of a running
// Master from the Gin route table. It is the single source of truth for
// the `routes_hash`, the route-derived capability list and the boot
// self-check that refuses to report readiness while a required contract
// route (PREPARE / FINALIZE / prewarm) is missing.
package routesurface

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
)

// Capability names derived from mounted routes. They are additive to the
// worker-backed runtime capabilities exposed by /api/v1/jobs/capabilities.
const (
	CapabilityJobsSubmit       = "route.jobs.submit"
	CapabilityJobsPrepare      = "route.jobs.prepare"
	CapabilityJobsFinalize     = "route.jobs.finalize"
	CapabilityJobsCapabilities = "route.jobs.capabilities"
	CapabilityAssetsPrewarm    = "route.assets.prewarm"
)

// routeCapability maps a mounted route to the capability it proves.
// A capability is exposed ONLY when its route is actually present in the
// router table — never hand-written.
type routeCapability struct {
	Method     string
	Path       string
	Capability string
}

var routeCapabilities = []routeCapability{
	{"POST", "/api/v1/jobs", CapabilityJobsSubmit},
	{"POST", "/api/v1/jobs/pre", CapabilityJobsPrepare},
	{"POST", "/api/v1/jobs/:id/finalize", CapabilityJobsFinalize},
	{"GET", "/api/v1/jobs/capabilities", CapabilityJobsCapabilities},
	{"POST", "/api/v1/assets/prewarm", CapabilityAssetsPrewarm},
}

// RequiredRoutes are the Producer<->Master contract routes the Master
// MUST have mounted before reporting readiness. The boot self-check fails
// closed when any of them is missing.
var RequiredRoutes = []string{
	"POST /api/v1/jobs/pre",
	"POST /api/v1/jobs/:id/finalize",
	"POST /api/v1/assets/prewarm",
}

// Surface is the computed route table projection.
type Surface struct {
	Hash         string   `json:"routes_hash"`
	Routes       []string `json:"routes,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	Missing      []string `json:"missing,omitempty"`
}

// Of computes the surface from a Gin engine's registered routes.
func Of(r *gin.Engine) Surface {
	if r == nil {
		return Surface{}
	}
	routes := make([]string, 0, 128)
	seen := make(map[string]bool)
	for _, info := range r.Routes() {
		key := info.Method + " " + info.Path
		if seen[key] {
			continue
		}
		seen[key] = true
		routes = append(routes, key)
	}
	sort.Strings(routes)
	sum := sha256.Sum256([]byte(strings.Join(routes, "\n")))
	surface := Surface{
		Hash:   hex.EncodeToString(sum[:]),
		Routes: routes,
	}
	for _, mapping := range routeCapabilities {
		if seen[mapping.Method+" "+mapping.Path] {
			surface.Capabilities = append(surface.Capabilities, mapping.Capability)
		}
	}
	sort.Strings(surface.Capabilities)
	for _, required := range RequiredRoutes {
		if !seen[required] {
			surface.Missing = append(surface.Missing, required)
		}
	}
	return surface
}

// MissingRoutes returns the required contract routes absent from the
// router table, in canonical order.
func MissingRoutes(r *gin.Engine) []string {
	return Of(r).Missing
}

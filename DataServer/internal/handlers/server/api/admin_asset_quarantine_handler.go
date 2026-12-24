package api

import (
	"context"
	"log"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// AssetQuarantineReleaser is the narrow admin surface used to clear an
// asset-level Andon quarantine (LEAN-09).
type AssetQuarantineReleaser interface {
	ReleaseAssetQuarantine(ctx context.Context, assetID string) (bool, error)
}

// UnquarantineAsset serves POST /api/v1/admin/assets/:asset_id/unquarantine.
// Auth is delegated to the upstream adminAuth middleware (VELOX_ADMIN_TOKEN).
func UnquarantineAsset(releaser AssetQuarantineReleaser) gin.HandlerFunc {
	return func(c *gin.Context) {
		if releaser == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "asset quarantine store unavailable"})
			return
		}
		assetID := strings.TrimSpace(c.Param("asset_id"))
		if assetID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "asset_id required"})
			return
		}
		released, err := releaser.ReleaseAssetQuarantine(c.Request.Context(), assetID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "release asset quarantine failed"})
			return
		}
		log.Printf("[AUDIT] admin asset unquarantine asset_id=%s released=%v actor=admin", assetID, released)
		c.JSON(http.StatusOK, gin.H{"asset_id": assetID, "released": released})
	}
}

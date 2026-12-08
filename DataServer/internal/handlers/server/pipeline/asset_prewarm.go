package pipeline

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
	"velox-shared/assetref"
	"velox-shared/controltransport"
)

type assetPrewarmRequest struct {
	RequestID string                    `json:"request_id"`
	WorkerID  string                    `json:"worker_id"`
	Assets    []assetPrewarmRequestItem `json:"assets"`
}

type assetPrewarmRequestItem struct {
	SHA256      string `json:"sha256"`
	DriveFileID string `json:"drive_file_id"`
	SourceURI   string `json:"source_uri,omitempty"`
	SizeBytes   int64  `json:"size_bytes"`
	Kind        string `json:"kind"`
	MIMEType    string `json:"mime_type,omitempty"`
}

// AssetPrewarm queues cache-only downloads on one explicitly selected worker.
// It never creates or mutates a job, task, render plan, or overlay projection.
func (h *Handlers) AssetPrewarm() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.assetPrewarmer == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_unavailable"})
			return
		}
		var body assetPrewarmRequest
		if err := c.ShouldBindJSON(&body); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset_prewarm_request"})
			return
		}
		body.RequestID = strings.TrimSpace(body.RequestID)
		body.WorkerID = strings.TrimSpace(body.WorkerID)
		if body.RequestID == "" || len(body.RequestID) > 128 || body.WorkerID == "" || len(body.Assets) == 0 || len(body.Assets) > 500 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "request_id_worker_id_and_1_to_500_assets_required"})
			return
		}
		assets := make([]controltransport.AssetPrewarmAsset, 0, len(body.Assets))
		seen := make(map[string]struct{}, len(body.Assets))
		for i, item := range body.Assets {
			hash, err := assetref.ParseContentHash(item.SHA256)
			item.SHA256 = strings.ToLower(hash.String())
			item.DriveFileID = strings.TrimSpace(item.DriveFileID)
			item.SourceURI = strings.TrimSpace(item.SourceURI)
			item.Kind = strings.ToLower(strings.TrimSpace(item.Kind))
			item.MIMEType = strings.TrimSpace(item.MIMEType)
			if err != nil || item.SizeBytes <= 0 || (item.DriveFileID == "" && item.SourceURI == "") || (item.Kind != "video" && item.Kind != "image" && item.Kind != "audio") {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset", "index": i})
				return
			}
			if item.SourceURI != "" {
				parsed, parseErr := url.Parse(item.SourceURI)
				if parseErr != nil || parsed.Scheme != "https" || parsed.Host == "" {
					c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "source_uri_must_be_https", "index": i})
					return
				}
			}
			if _, ok := seen[item.SHA256]; ok {
				continue
			}
			seen[item.SHA256] = struct{}{}
			assets = append(assets, controltransport.AssetPrewarmAsset{
				SHA256: item.SHA256, DriveFileID: item.DriveFileID, SourceURI: item.SourceURI,
				SizeBytes: item.SizeBytes, Kind: item.Kind, MIMEType: item.MIMEType,
			})
		}
		if err := h.assetPrewarmer.SendAssetPrewarm(c.Request.Context(), body.WorkerID, body.RequestID, assets); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_dispatch_failed", "detail": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"ok": true, "request_id": body.RequestID, "worker_id": body.WorkerID,
			"queued_assets": len(assets), "mode": "cache_only",
		})
	}
}

package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/config"
	"velox-server/internal/store"
	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-shared/controltransport"
)

type assetPrewarmRequest struct {
	RequestID string                    `json:"request_id"`
	WorkerID  string                    `json:"worker_id"`
	Assets    []assetPrewarmRequestItem `json:"assets"`
}

type assetPrewarmRequestItem struct {
	SHA256       string `json:"sha256"`
	DriveFileID  string `json:"drive_file_id"`
	SourceURI    string `json:"source_uri,omitempty"`
	SizeBytes    int64  `json:"size_bytes"`
	Kind         string `json:"kind"`
	MIMEType     string `json:"mime_type,omitempty"`
	CertifyVideo bool   `json:"certify_video,omitempty"`
}

type AssetPrewarmCertifier interface {
	BuildStandaloneVideoSourceCertification(contract.AssetRefV2) (contract.VideoSourceCertificationV1, string, error)
	HasVideoSourceCertificate(context.Context, string) (bool, error)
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
		seen := make(map[string]assetPrewarmRequestItem, len(body.Assets))
		indices := make(map[string]int, len(body.Assets))
		certificationsQueued := 0
		for i, item := range body.Assets {
			hash, err := assetref.ParseContentHash(item.SHA256)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset", "index": i})
				return
			}
			item.SHA256 = strings.ToLower(hash.String())
			item.DriveFileID = strings.TrimSpace(item.DriveFileID)
			item.SourceURI = strings.TrimSpace(item.SourceURI)
			item.Kind = strings.ToLower(strings.TrimSpace(item.Kind))
			item.MIMEType = strings.TrimSpace(item.MIMEType)
			if item.SizeBytes <= 0 || (item.DriveFileID == "" && item.SourceURI == "") || (item.Kind != "video" && item.Kind != "image" && item.Kind != "audio") || (item.CertifyVideo && item.Kind != "video") {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset", "index": i})
				return
			}
			if item.SourceURI != "" {
				if sourceErr := validateAssetPrewarmSourceURI(item.SourceURI, h.cfg); sourceErr != nil {
					rejection := gin.H{"ok": false, "error": "source_uri_rejected", "index": i}
					if parsed, parseErr := url.Parse(item.SourceURI); parseErr == nil && parsed.Hostname() != "" {
						rejection["host"] = parsed.Hostname()
					}
					var ssrfErr *SSRFValidationError
					if errors.As(sourceErr, &ssrfErr) {
						rejection["reason"] = ssrfErr.Reason
					} else {
						rejection["reason"] = "invalid_source_uri"
					}
					rejection["message"] = sourceErr.Error()
					c.JSON(http.StatusBadRequest, rejection)
					return
				}
			}
			certificationRequestJSON := ""
			if item.CertifyVideo {
				certifier := h.assetPrewarmCertifier
				if certifier == nil && h.assetService != nil {
					certifier = h.assetService
				}
				if certifier == nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "video_source_certification_unavailable"})
					return
				}
				assetID := item.DriveFileID
				if assetID == "" {
					assetID = "sha256:" + item.SHA256
				}
				source := contract.AssetRefV2{
					AssetID: assetID, AssetKey: assetID,
					SHA256: item.SHA256, SizeBytes: item.SizeBytes, Kind: "video", MIME: item.MIMEType,
					DriveFileID: item.DriveFileID,
				}
				if item.DriveFileID != "" {
					source.SourceKind = "drive"
				}
				request, _, buildErr := certifier.BuildStandaloneVideoSourceCertification(source)
				if buildErr != nil {
					c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_video_certification_source", "index": i})
					return
				}
				alreadyCertified, certErr := certifier.HasVideoSourceCertificate(c.Request.Context(), item.SHA256)
				if certErr != nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "video_source_certificate_lookup_failed"})
					return
				}
				if !alreadyCertified {
					encoded, marshalErr := json.Marshal(request)
					if marshalErr != nil {
						c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "video_certification_request_encode_failed"})
						return
					}
					certificationRequestJSON = string(encoded)
				}
			}
			if previous, ok := seen[item.SHA256]; ok {
				if previous.SizeBytes != item.SizeBytes || previous.DriveFileID != item.DriveFileID || previous.SourceURI != item.SourceURI || previous.Kind != item.Kind || previous.MIMEType != item.MIMEType {
					c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "conflicting_asset_identity", "index": i})
					return
				}
				if certificationRequestJSON != "" && assets[indices[item.SHA256]].CertificationRequestJSON == "" {
					assets[indices[item.SHA256]].CertificationRequestJSON = certificationRequestJSON
					certificationsQueued++
				}
				continue
			}
			seen[item.SHA256] = item
			if certificationRequestJSON != "" {
				certificationsQueued++
			}
			indices[item.SHA256] = len(assets)
			assets = append(assets, controltransport.AssetPrewarmAsset{
				SHA256: item.SHA256, DriveFileID: item.DriveFileID, SourceURI: item.SourceURI,
				SizeBytes: item.SizeBytes, Kind: item.Kind, MIMEType: item.MIMEType,
				CertificationRequestJSON: certificationRequestJSON,
			})
		}
		if h.assetPrewarmTracker != nil {
			clientID := strings.TrimSpace(ClientIDFromContext(c))
			if clientID == "" {
				c.JSON(http.StatusUnauthorized, gin.H{"ok": false, "error": "asset_prewarm_owner_required"})
				return
			}
			req := store.AssetPrewarmRequestCreate{RequestID: body.RequestID, WorkerID: body.WorkerID, OwnerClientID: clientID}
			type assetIdentity struct {
				SHA256       string `json:"sha256"`
				DriveFileID  string `json:"drive_file_id"`
				SizeBytes    int64  `json:"size_bytes"`
				Kind         string `json:"kind"`
				MIMEType     string `json:"mime_type"`
				CertifyVideo bool   `json:"certify_video"`
			}
			identities := make([]assetIdentity, 0, len(assets))
			for _, asset := range assets {
				identities = append(identities, assetIdentity{
					SHA256: asset.SHA256, DriveFileID: asset.DriveFileID, SizeBytes: asset.SizeBytes,
					Kind: asset.Kind, MIMEType: asset.MIMEType, CertifyVideo: asset.CertificationRequestJSON != "",
				})
			}
			sort.Slice(identities, func(i, j int) bool { return identities[i].SHA256 < identities[j].SHA256 })
			identity, marshalErr := json.Marshal(struct {
				WorkerID string
				Assets   []assetIdentity
			}{WorkerID: body.WorkerID, Assets: identities})
			if marshalErr != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "asset_prewarm_identity_failed"})
				return
			}
			req.RequestHash = fmt.Sprintf("%x", sha256.Sum256(identity))
			for _, asset := range assets {
				req.Items = append(req.Items, store.AssetPrewarmRequestItemCreate{
					SHA256: asset.SHA256, SizeBytes: asset.SizeBytes, Kind: asset.Kind,
					CertifyVideo: asset.CertificationRequestJSON != "",
				})
			}
			created, persistErr := h.assetPrewarmTracker.CreateAssetPrewarmRequest(c.Request.Context(), req)
			if persistErr != nil {
				if errors.Is(persistErr, store.ErrAssetPrewarmIdempotencyConflict) {
					c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "asset_prewarm_request_conflict"})
					return
				}
				c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_state_unavailable"})
				return
			}
			if !created {
				view, readErr := h.assetPrewarmTracker.GetAssetPrewarmRequestForClient(c.Request.Context(), body.RequestID, clientID)
				if readErr != nil || view == nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_state_read_failed"})
					return
				}
				if view.State == "EXPIRED" {
					c.JSON(http.StatusGone, gin.H{"ok": false, "error": "asset_prewarm_request_expired", "request_id": body.RequestID, "expires_at": view.ExpiresAt})
					return
				}
				if view.State == "QUEUED" || view.State == "RUNNING" {
					if err := h.assetPrewarmer.SendAssetPrewarm(c.Request.Context(), body.WorkerID, body.RequestID, assets); err != nil {
						_ = h.assetPrewarmTracker.FailAssetPrewarmDispatch(c.Request.Context(), body.RequestID)
						c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_dispatch_failed"})
						return
					}
				}
				c.JSON(http.StatusAccepted, gin.H{
					"ok": true, "request_id": body.RequestID, "worker_id": body.WorkerID,
					"queued_assets": len(assets), "certifications_queued": certificationsQueued, "mode": "cache_only", "status": view.State, "idempotent": true,
				})
				return
			}
		}
		if err := h.assetPrewarmer.SendAssetPrewarm(c.Request.Context(), body.WorkerID, body.RequestID, assets); err != nil {
			if h.assetPrewarmTracker != nil {
				_ = h.assetPrewarmTracker.FailAssetPrewarmDispatch(c.Request.Context(), body.RequestID)
			}
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_dispatch_failed", "detail": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"ok": true, "request_id": body.RequestID, "worker_id": body.WorkerID,
			"queued_assets": len(assets), "certifications_queued": certificationsQueued, "mode": "cache_only",
		})
	}
}

func (h *Handlers) AssetPrewarmStatus() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.assetPrewarmTracker == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_prewarm_state_unavailable"})
			return
		}
		requestID := strings.TrimSpace(c.Param("request_id"))
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if requestID == "" || clientID == "" {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "asset_prewarm_request_not_found"})
			return
		}
		view, err := h.assetPrewarmTracker.GetAssetPrewarmRequestForClient(c.Request.Context(), requestID, clientID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "asset_prewarm_state_read_failed"})
			return
		}
		if view == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "asset_prewarm_request_not_found"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true, "request": view})
	}
}

func validateAssetPrewarmSourceURI(raw string, cfg *config.Config) error {
	if cfg == nil {
		return fmt.Errorf("source policy is not configured")
	}
	if _, err := assetref.ParseCanonicalWire(strings.TrimSpace(raw)); err == nil {
		return nil
	}
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.User != nil || parsed.Scheme != "https" || parsed.Hostname() == "" {
		return fmt.Errorf("source URI is malformed or contains credentials")
	}
	if port := parsed.Port(); port != "" && port != "443" {
		return fmt.Errorf("source URI port is not allowed")
	}
	return ValidateExternalURL(raw, cfg.AllowedExternalDomains, cfg.Runtime.AllowLoopbackAdminAuthDev)
}

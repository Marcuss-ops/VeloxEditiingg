package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/inputsecurity"
	targetpublishing "velox-server/internal/publishing"
	"velox-server/internal/socialclient"
)

const (
	maxDirectPublishTargets      = 100
	directPublishMaxFormOverhead = 2 << 20
)

type directPublishDelivery struct {
	DestinationID    string `json:"destination_id"`
	SocialDeliveryID string `json:"social_delivery_id,omitempty"`
	Status           string `json:"status"`
	RemoteMediaID    string `json:"remote_media_id,omitempty"`
	RequestedPrivacy string `json:"requested_privacy,omitempty"`
	EffectivePrivacy string `json:"effective_privacy,omitempty"`
	PrivacyCheckedAt string `json:"privacy_checked_at,omitempty"`
	Error            string `json:"error,omitempty"`
}

func projectLiveDirectDelivery(item *directPublishDelivery, status *socialclient.DeliveryStatusResponse) {
	if item == nil || status == nil {
		return
	}
	item.Status = status.PublishStatus
	item.RemoteMediaID = status.RemoteMediaID
	item.RequestedPrivacy = status.RequestedPrivacy
	item.EffectivePrivacy = status.EffectivePrivacy
	item.PrivacyCheckedAt = status.PrivacyCheckedAt
	item.Error = status.LastErrorCode
	if status.LastErrorMessage != "" {
		item.Error = status.LastErrorMessage
	}
}

func directDeliveryCanRetry(item *directPublishDelivery) bool {
	if item == nil || strings.TrimSpace(item.SocialDeliveryID) == "" || strings.TrimSpace(item.RemoteMediaID) == "" {
		return false
	}
	status := strings.ToLower(strings.TrimSpace(item.Status))
	return status == "failed" || status == "retry_wait"
}

type directPublishResponse struct {
	OK            bool                    `json:"ok"`
	PublicationID string                  `json:"publication_id"`
	AssetID       string                  `json:"asset_id,omitempty"`
	SHA256        string                  `json:"sha256,omitempty"`
	SizeBytes     int64                   `json:"size_bytes,omitempty"`
	DurationMS    int64                   `json:"duration_ms,omitempty"`
	PrivacyStatus string                  `json:"privacy_status"`
	AcceptedCount int                     `json:"accepted_count"`
	FailedCount   int                     `json:"failed_count"`
	Deliveries    []directPublishDelivery `json:"deliveries"`
}

// DirectSocialPublish accepts an already-final MP4 as multipart field `file`
// and fans it out through InstaEdit's existing durable delivery queue. The
// renderer/worker is not involved. Required form fields are workspace_id,
// idempotency_key, publishing_targets (JSON array using the job selector
// shape), and publication_metadata (JSON object). OAuth remains in InstaEdit.
func (h *Handlers) DirectSocialPublish() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := KeyFromContext(c)
		if key == nil || !key.HasScope("jobs.submit") || !key.HasScope("social.channels.read") {
			c.JSON(http.StatusForbidden, gin.H{"ok": false, "error": "m2m_scope_rejected", "message": "jobs.submit and social.channels.read scopes required"})
			return
		}
		if h == nil || h.store == nil || h.assetService == nil || h.socialClient == nil || h.targetResolver == nil || h.artifactBlobStore == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "direct_publish_unavailable"})
			return
		}
		if h.socialClient.DirectAssetDownloadURL("probe") == "" {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "direct_publish_download_url_unavailable"})
			return
		}

		policy := h.assetService.SecurityPolicy()
		maxBytes := policy.MaxBytes
		if maxBytes <= 0 {
			maxBytes = 256 << 20
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes+directPublishMaxFormOverhead)
		if err := c.Request.ParseMultipartForm(8 << 20); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				c.JSON(http.StatusRequestEntityTooLarge, gin.H{"ok": false, "error": "video_too_large"})
			} else {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_multipart_form"})
			}
			return
		}
		if c.Request.MultipartForm != nil {
			defer c.Request.MultipartForm.RemoveAll()
		}

		workspaceID, err := strconv.ParseInt(strings.TrimSpace(c.PostForm("workspace_id")), 10, 64)
		if err != nil || workspaceID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_workspace_id"})
			return
		}
		if key.WorkspaceID <= 0 || key.WorkspaceID != workspaceID {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "workspace_not_found"})
			return
		}
		idempotencyKey := strings.TrimSpace(c.PostForm("idempotency_key"))
		if _, invalid := ValidateIdempotencyKey(idempotencyKey); invalid {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_idempotency_key"})
			return
		}

		var targets []SubmitPublishingTarget
		if err := json.Unmarshal([]byte(c.PostForm("publishing_targets")), &targets); err != nil || len(targets) == 0 || len(targets) > maxDirectPublishTargets {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_publishing_targets", "max_targets": maxDirectPublishTargets})
			return
		}
		for i := range targets {
			if targets[i].WorkspaceID != workspaceID {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "publishing_target_workspace_mismatch", "index": i})
				return
			}
		}
		var metadata map[string]interface{}
		if err := json.Unmarshal([]byte(c.PostForm("publication_metadata")), &metadata); err != nil || len(metadata) == 0 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_publication_metadata"})
			return
		}
		if title, _ := metadata["title"].(string); strings.TrimSpace(title) == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "publication_title_required"})
			return
		}
		privacyStatus, _ := metadata["privacy_status"].(string)
		privacyStatus = strings.ToLower(strings.TrimSpace(privacyStatus))
		if privacyStatus == "" {
			privacyStatus = "private"
			metadata["privacy_status"] = privacyStatus
		}
		if privacyStatus != "private" && privacyStatus != "unlisted" && privacyStatus != "public" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_privacy_status", "allowed": []string{"private", "unlisted", "public"}})
			return
		}

		resolvedTargets, err := h.resolveDirectSocialTargets(c.Request.Context(), workspaceID, targets)
		if err != nil {
			status, body, headers := publishingTargetErrorEnvelope(err)
			for name, values := range headers {
				for _, value := range values {
					c.Header(name, value)
				}
			}
			c.JSON(status, body)
			return
		}

		header, err := c.FormFile("file")
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "mp4_file_required"})
			return
		}
		if !strings.EqualFold(filepath.Ext(header.Filename), ".mp4") {
			c.JSON(http.StatusUnsupportedMediaType, gin.H{"ok": false, "error": "mp4_file_required"})
			return
		}
		if header.Size <= 0 || header.Size > maxBytes {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{"ok": false, "error": "video_size_out_of_range"})
			return
		}
		asset, err := h.registerDirectMP4(c.Request.Context(), header, policy)
		if err != nil {
			log.Printf("[SOCIAL_PUBLISH] direct MP4 registration rejected: %v", err)
			c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "invalid_mp4"})
			return
		}
		media, err := h.assetService.GetMediaMetadata(c.Request.Context(), asset.AssetID)
		if err != nil || !isDirectMP4Metadata(media) {
			c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "mp4_probe_failed"})
			return
		}

		response := directPublishResponse{
			OK: true, AssetID: asset.AssetID, SHA256: asset.SHA256,
			SizeBytes: asset.SizeBytes, DurationMS: media.DurationMs,
			PrivacyStatus: privacyStatus,
			Deliveries:    make([]directPublishDelivery, 0, len(resolvedTargets)),
		}
		response.PublicationID = stableDirectPublicationID(workspaceID, idempotencyKey)
		batch := socialclient.DeliverArtifactBatchRequest{Deliveries: make([]socialclient.DeliverArtifactRequest, 0, len(resolvedTargets))}
		for _, target := range resolvedTargets {
			localID := targetpublishing.DestinationIDForExternal(target.ExternalDestinationID)
			deliveryKey := stableDirectIdempotencyKey(idempotencyKey, localID)
			externalDeliveryID := stableDirectDeliveryID(deliveryKey)
			request := socialclient.DeliverArtifactRequest{
				ContractVersion:       socialclient.ContractVersionDelivery,
				ExternalDeliveryID:    externalDeliveryID,
				IdempotencyKey:        deliveryKey,
				ExternalDestinationID: target.ExternalDestinationID,
				Artifact: socialclient.ArtifactPayload{
					ArtifactID:  "direct_" + asset.AssetID,
					SHA256:      asset.SHA256,
					SizeBytes:   asset.SizeBytes,
					MimeType:    "video/mp4",
					DownloadURL: h.socialClient.DirectAssetDownloadURL(asset.AssetID),
				},
				Metadata: cloneDirectMetadata(metadata),
			}
			batch.Deliveries = append(batch.Deliveries, request)
			response.Deliveries = append(response.Deliveries, directPublishDelivery{DestinationID: localID, Status: "pending", RequestedPrivacy: privacyStatus})
		}
		requestHash, hashErr := directPublicationRequestHash(asset.SHA256, privacyStatus, batch.Deliveries)
		if hashErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_hash_failed"})
			return
		}
		if err := h.persistDirectPublication(c.Request.Context(), workspaceID, idempotencyKey, requestHash, response); err != nil {
			if errors.Is(err, errDirectPublicationConflict) {
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "idempotency_key_conflict"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_persistence_failed"})
			return
		}
		batchResult, sendErr := h.socialClient.DeliverArtifactBatch(c.Request.Context(), batch)
		if sendErr != nil {
			for i := range response.Deliveries {
				response.Deliveries[i].Status = "failed_to_enqueue"
				response.Deliveries[i].Error = directPublishErrorCode(sendErr)
			}
			response.FailedCount = len(response.Deliveries)
			response.OK = false
			_ = h.updateDirectPublication(c.Request.Context(), response)
			c.JSON(http.StatusBadGateway, response)
			return
		}
		for i, item := range batchResult.Deliveries {
			response.Deliveries[i].Status = item.Status
			response.Deliveries[i].SocialDeliveryID = item.SocialDeliveryID
			response.Deliveries[i].Error = item.Error
		}
		response.AcceptedCount = batchResult.AcceptedCount
		response.FailedCount = batchResult.FailedCount
		if err := h.updateDirectPublication(c.Request.Context(), response); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_state_persistence_failed", "publication_id": response.PublicationID})
			return
		}
		if response.AcceptedCount == 0 {
			response.OK = false
			c.JSON(http.StatusUnprocessableEntity, response)
			return
		}
		response.OK = response.FailedCount == 0
		c.JSON(http.StatusAccepted, response)
	}
}

type directSocialTarget struct {
	ExternalDestinationID string
}

// resolveDirectSocialTargets validates direct-upload selectors against a fresh
// InstaEdit catalog snapshot. Unlike queued render jobs, direct publishing
// does not create a Velox delivery-plan row, so requiring a second local copy
// of every InstaEdit destination would reject valid live channels.
func (h *Handlers) resolveDirectSocialTargets(ctx context.Context, workspaceID int64, targets []SubmitPublishingTarget) ([]directSocialTarget, error) {
	if h == nil || h.targetResolver == nil || workspaceID <= 0 || len(targets) == 0 {
		return nil, targetpublishing.ErrInvalidRequest
	}
	catalogs := make(map[string]*targetpublishing.Catalog)
	selected := make([]directSocialTarget, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	add := func(externalID string) error {
		externalID = strings.TrimSpace(externalID)
		if externalID == "" {
			return fmt.Errorf("%w: external destination id is empty", targetpublishing.ErrTargetDestinationInvalid)
		}
		if _, ok := seen[externalID]; ok {
			return nil
		}
		seen[externalID] = struct{}{}
		selected = append(selected, directSocialTarget{
			ExternalDestinationID: externalID,
		})
		if len(selected) > maxDirectPublishTargets {
			return fmt.Errorf("%w: resolved selection exceeds %d destinations", targetpublishing.ErrInvalidRequest, maxDirectPublishTargets)
		}
		return nil
	}

	for i := range targets {
		target := targets[i]
		if target.WorkspaceID != workspaceID {
			return nil, fmt.Errorf("%w: publishing_targets[%d] workspace mismatch", targetpublishing.ErrInvalidRequest, i)
		}
		platform := strings.ToLower(strings.TrimSpace(target.Platform))
		if platform == "" {
			return nil, fmt.Errorf("%w: publishing_targets[%d].platform is required", targetpublishing.ErrInvalidRequest, i)
		}
		catalog := catalogs[platform]
		if catalog == nil {
			var err error
			catalog, err = h.targetResolver.ResolveCatalog(ctx, targetpublishing.CatalogRequest{WorkspaceID: workspaceID, Platform: platform})
			if err != nil {
				return nil, err
			}
			catalogs[platform] = catalog
		}

		switch strings.ToLower(strings.TrimSpace(target.Type)) {
		case "channel":
			matches := make([]targetpublishing.Channel, 0, 1)
			if name := strings.TrimSpace(target.ChannelName); name != "" {
				for _, channel := range catalog.Channels {
					if strings.EqualFold(strings.TrimSpace(channel.Name), name) {
						matches = append(matches, channel)
					}
				}
			} else {
				id := strings.TrimSpace(target.DestinationID)
				for _, channel := range catalog.Channels {
					if channel.DestinationID == id {
						matches = append(matches, channel)
					}
				}
			}
			if len(matches) == 0 {
				return nil, fmt.Errorf("%w: publishing_targets[%d]", targetpublishing.ErrTargetNotFound, i)
			}
			if len(matches) > 1 {
				return nil, fmt.Errorf("%w: channel_name=%q", targetpublishing.ErrChannelNameAmbiguous, target.ChannelName)
			}
			channel := matches[0]
			if !channel.Eligible || channel.WorkspaceID != workspaceID || channel.Platform != platform {
				return nil, fmt.Errorf("%w: publishing_targets[%d]", targetpublishing.ErrTargetNotPublishable, i)
			}
			if err := add(channel.ExternalDestinationID); err != nil {
				return nil, err
			}
		case "group":
			var group *targetpublishing.Group
			for j := range catalog.Groups {
				if catalog.Groups[j].GroupID == target.GroupID {
					group = &catalog.Groups[j]
					break
				}
			}
			if group == nil {
				return nil, fmt.Errorf("%w: group_id=%d", targetpublishing.ErrGroupNotFound, target.GroupID)
			}
			if !group.Eligible || group.WorkspaceID != workspaceID || len(group.Members) == 0 {
				return nil, fmt.Errorf("%w: group_id=%d", targetpublishing.ErrGroupNotPublishable, target.GroupID)
			}
			for _, member := range group.Members {
				if (member.WorkspaceID != 0 && member.WorkspaceID != workspaceID) || !member.Enabled || !member.CanPost || !directOptionalBoolTrue(member.AccountActive) || !directOptionalBoolTrue(member.WorkspaceBindingEnabled) || !member.Capabilities.UploadVideo {
					return nil, fmt.Errorf("%w: group_id=%d member account=%d", targetpublishing.ErrGroupNotPublishable, target.GroupID, member.PlatformAccountID)
				}
				if err := add(member.ExternalDestinationID); err != nil {
					return nil, err
				}
			}
		default:
			return nil, fmt.Errorf("%w: unsupported target type %q", targetpublishing.ErrInvalidRequest, target.Type)
		}
	}
	if len(selected) == 0 {
		return nil, targetpublishing.ErrTargetNotPublishable
	}
	return selected, nil
}

func directOptionalBoolTrue(value *bool) bool {
	return value == nil || *value
}

func (h *Handlers) registerDirectMP4(ctx context.Context, header *multipart.FileHeader, policy inputsecurity.Policy) (*voiceoverassets.Asset, error) {
	if h == nil || h.assetService == nil || header == nil {
		return nil, errors.New("asset service unavailable")
	}
	maxBytes := policy.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 256 << 20
	}
	tempDir := strings.TrimSpace(policy.TempDir)
	if tempDir == "" && h.cfg != nil {
		tempDir = strings.TrimSpace(h.cfg.Runtime.DataDir)
	}
	if tempDir == "" {
		return nil, errors.New("secure upload staging directory unavailable")
	}
	if err := os.MkdirAll(tempDir, 0o700); err != nil {
		return nil, errors.New("secure upload staging directory unavailable")
	}
	tmp, err := os.CreateTemp(tempDir, ".direct-social-upload-*.mp4")
	if err != nil {
		return nil, errors.New("could not stage uploaded video")
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return nil, errors.New("could not protect staged video")
	}
	in, err := header.Open()
	if err != nil {
		_ = tmp.Close()
		return nil, errors.New("could not read uploaded video")
	}
	n, copyErr := io.Copy(tmp, io.LimitReader(in, maxBytes+1))
	_ = in.Close()
	closeErr := tmp.Close()
	if copyErr != nil || closeErr != nil {
		return nil, errors.New("could not stage uploaded video")
	}
	if n <= 0 || n > maxBytes || (header.Size > 0 && n != header.Size) {
		return nil, errors.New("uploaded video size is invalid")
	}
	asset, err := h.assetService.ResolveAndRegister(ctx, voiceoverassets.ResolveAssetCommand{
		Kind: "direct_social_upload", Reference: tmpPath, SourceType: "direct_social_upload",
		PreRegistrationValidation: func(probeCtx context.Context, path, mimeType string, _ int64) (*voiceoverassets.MediaMetadata, error) {
			if !strings.EqualFold(strings.TrimSpace(mimeType), "video/mp4") {
				return nil, fmt.Errorf("direct upload media type %q is not video/mp4", mimeType)
			}
			meta, probeErr := h.assetService.ProbeMediaMetadata(probeCtx, path)
			if probeErr != nil {
				return nil, probeErr
			}
			if !isDirectMP4Metadata(meta) {
				return nil, errors.New("uploaded file is not a valid MP4 video")
			}
			return meta, nil
		},
	})
	if err != nil {
		return nil, err
	}
	if asset == nil || asset.Status != voiceoverassets.AssetStatusReady || asset.Kind != "direct_social_upload" || asset.SizeBytes != n || asset.SHA256 == "" {
		return nil, errors.New("uploaded video did not pass registry verification")
	}
	return asset, nil
}

func isDirectMP4Metadata(meta *voiceoverassets.MediaMetadata) bool {
	if meta == nil || meta.DurationMs <= 0 || strings.TrimSpace(meta.VideoCodec) == "" {
		return false
	}
	// ffprobe reports ISO-BMFF MP4 as "mov,mp4,m4a,..."; the canonical
	// metadata resolver stores its first token ("mov"). The byte-level
	// security validator has already required the detected MIME to be video/mp4.
	container := strings.ToLower(strings.TrimSpace(meta.Container))
	return container == "mov" || strings.Contains(container, "mp4")
}

func stableDirectDeliveryID(key string) string {
	digest := sha256.Sum256([]byte(key))
	return "delivery_" + hex.EncodeToString(digest[:16])
}

func stableDirectIdempotencyKey(key, destinationID string) string {
	digest := sha256.Sum256([]byte(key + "\x00" + destinationID))
	return "direct_" + hex.EncodeToString(digest[:])
}

func cloneDirectMetadata(in map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func directPublishErrorCode(err error) string {
	switch {
	case errors.Is(err, socialclient.ErrRateLimit):
		return "social_rate_limited"
	case errors.Is(err, socialclient.ErrAuth):
		return "social_auth_failed"
	case errors.Is(err, socialclient.ErrNotConfigured):
		return "social_api_unavailable"
	case errors.Is(err, socialclient.ErrTransient):
		return "social_temporarily_unavailable"
	default:
		return "social_delivery_rejected"
	}
}

// DirectSocialAssetDownload serves an immutable creator-uploaded asset only
// to InstaEdit, authenticated with the shared server-to-server token.
func (h *Handlers) DirectSocialAssetDownload() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.assetService == nil || h.artifactBlobStore == nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "asset_storage_unavailable"})
			return
		}
		asset, err := h.assetService.Get(c.Request.Context(), strings.TrimSpace(c.Param("asset_id")))
		if err != nil || asset == nil || asset.Status != voiceoverassets.AssetStatusReady || asset.Kind != "direct_social_upload" || asset.StorageProvider != "local" || asset.SizeBytes <= 0 || len(asset.SHA256) != 64 {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		file, err := h.artifactBlobStore.ReadFinal(asset.StorageKey)
		if err != nil {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		defer file.Close()
		stat, err := file.Stat()
		if err != nil || !stat.Mode().IsRegular() || stat.Size() != asset.SizeBytes {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		c.Header("Content-Type", "video/mp4")
		c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": "video.mp4"}))
		c.Header("X-Content-SHA256", asset.SHA256)
		c.Header("ETag", `"sha256-`+asset.SHA256+`"`)
		http.ServeContent(c.Writer, c.Request, "video.mp4", stat.ModTime(), file)
	}
}

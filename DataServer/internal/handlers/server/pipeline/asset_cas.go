package pipeline

import (
	"encoding/hex"
	"fmt"
	"mime"
	"net/http"
	"os"
	"strings"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/store"
	"velox-shared/assetref"
)

const (
	assetCASMaxManifestItems = 500
	assetCASMaxRequestBytes  = 64 << 10
	assetCASDefaultMaxBytes  = 256 << 20
)

type assetCASMissingRequest struct {
	Assets []assetCASIdentity `json:"assets"`
}

type assetCASIdentity struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// AssetCASMissing reports only assets absent from the verified local CAS. It
// uses the registry identity and file size, never rereads a blob's contents.
func (h *Handlers) AssetCASMissing() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.store == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_cas_store_unavailable"})
			return
		}
		if strings.TrimSpace(ClientIDFromContext(c)) == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"ok": false, "error": "asset_cas_owner_required"})
			return
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, assetCASMaxRequestBytes)
		var body assetCASMissingRequest
		if err := c.ShouldBindJSON(&body); err != nil || len(body.Assets) == 0 || len(body.Assets) > assetCASMaxManifestItems {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset_cas_manifest"})
			return
		}

		repo := store.NewSQLiteAssetRepository(h.store)
		missing := make([]assetCASIdentity, 0, len(body.Assets))
		seen := make(map[string]int64, len(body.Assets))
		for i, item := range body.Assets {
			hash, err := canonicalAssetCASHash(item.SHA256)
			if err != nil || item.SizeBytes <= 0 {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset_identity", "index": i})
				return
			}
			item.SHA256 = hash
			if previous, ok := seen[hash]; ok {
				if previous != item.SizeBytes {
					c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "conflicting_asset_identity", "index": i})
					return
				}
				continue
			}
			seen[hash] = item.SizeBytes
			record, err := repo.GetBySHA256(c.Request.Context(), hash)
			if err != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_cas_lookup_failed"})
				return
			}
			if record == nil {
				missing = append(missing, item)
				continue
			}
			present, err := inspectLocalCASRecord(record, item.SizeBytes)
			if err != nil {
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "asset_cas_reconciliation_required", "index": i})
				return
			}
			if !present {
				missing = append(missing, item)
			}
		}
		c.JSON(http.StatusOK, gin.H{"ok": true, "missing": missing, "checked": len(seen)})
	}
}

// AssetCASUpload accepts a single raw blob. Content is streamed directly into
// the asset service's CAS staging path, then hashed, validated, promoted, and
// registered by the shared admission pipeline.
func (h *Handlers) AssetCASUpload() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.store == nil || h.assetService == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_cas_unavailable"})
			return
		}
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if clientID == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"ok": false, "error": "asset_cas_owner_required"})
			return
		}
		hash, err := canonicalAssetCASHash(c.Param("sha256"))
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset_sha256"})
			return
		}
		kind := strings.ToLower(strings.TrimSpace(c.Query("kind")))
		if kind != "video" && kind != "image" && kind != "audio" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_asset_kind"})
			return
		}
		contentType, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
		if err != nil || contentType == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "content_type_required"})
			return
		}
		if c.Request.ContentLength <= 0 {
			c.JSON(http.StatusLengthRequired, gin.H{"ok": false, "error": "content_length_required"})
			return
		}
		maxBytes := h.assetService.SecurityPolicy().MaxBytes
		if maxBytes <= 0 {
			maxBytes = assetCASDefaultMaxBytes
		}
		if c.Request.ContentLength > maxBytes {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{"ok": false, "error": "asset_too_large", "max_bytes": maxBytes})
			return
		}

		lockIndexBytes := make([]byte, 1)
		_, _ = hex.Decode(lockIndexBytes, []byte(hash[:2]))
		lock := &h.assetCASLocks[int(lockIndexBytes[0])]
		lock.Lock()
		defer lock.Unlock()

		repo := store.NewSQLiteAssetRepository(h.store)
		record, err := repo.GetBySHA256(c.Request.Context(), hash)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_cas_lookup_failed"})
			return
		}
		if record != nil {
			present, inspectErr := inspectLocalCASRecord(record, c.Request.ContentLength)
			if inspectErr != nil {
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "asset_cas_reconciliation_required"})
				return
			}
			if present {
				c.JSON(http.StatusOK, gin.H{"ok": true, "asset_id": record.AssetID, "sha256": record.SHA256, "size_bytes": record.SizeBytes, "status": record.Status, "idempotent": true})
				return
			}
		}

		cmd := voiceoverassets.ResolveAssetCommand{
			Kind: kind, Reference: fmt.Sprintf("producer-cas://%s/%s", clientID, hash),
			SourceType: "producer_cas", ExpectedSHA256: hash,
			ExpectedSizeBytes: c.Request.ContentLength,
		}
		asset, err := h.assetService.RegisterReader(c.Request.Context(), cmd, c.Request.Body, contentType)
		if err != nil || asset == nil {
			c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "asset_cas_validation_failed"})
			return
		}
		c.JSON(http.StatusCreated, gin.H{"ok": true, "asset_id": asset.AssetID, "sha256": asset.SHA256, "size_bytes": asset.SizeBytes, "status": asset.Status, "idempotent": false})
	}
}

func canonicalAssetCASHash(raw string) (string, error) {
	hash, err := assetref.ParseContentHash(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	return strings.ToLower(hash.String()), nil
}

func inspectLocalCASRecord(record *store.AssetRecord, expectedSize int64) (bool, error) {
	if record == nil || record.Status != voiceoverassets.AssetStatusReady || record.SizeBytes != expectedSize ||
		record.StorageProvider != "local" || strings.TrimSpace(record.StorageKey) == "" {
		return false, fmt.Errorf("asset is not a ready local CAS entry")
	}
	info, err := os.Stat(record.StorageKey)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() != expectedSize {
		return false, fmt.Errorf("asset registry and local CAS file disagree")
	}
	return true, nil
}

package assets

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	driveintegration "velox-server/internal/integrations/drive"
	"velox-server/internal/repository"
	workersreg "velox-server/internal/workers"
	"velox-shared/contract"
)

// Handler serves registered assets to remote workers. A local final blob is an
// optional fast path; otherwise the saved external source (for example Drive)
// is resolved and streamed at execution time.
//
// Uses the canonical AssetService (DB as source of truth) + BlobStore
// for all asset resolution and serving.
type Handler struct {
	tokenMgr      *workersreg.TokenManager
	assetSvc      *voiceoverassets.AssetService
	blobStore     repository.BlobStore
	driveSvc      *driveintegration.Service
	materializeMu sync.Mutex
	materializing map[string]*materializationCall
}

// PreparedWindowByIdentity returns a previously registered certified window.
// The identity is derived from source bytes/window and encoder profile, not
// from the timeline placement, so independent jobs can reuse the same blob.
func (h *Handler) PreparedWindowByIdentity() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !h.authorizeWorker(c) {
			return
		}
		if h.assetSvc == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "asset service unavailable"})
			return
		}
		identity := strings.TrimSpace(c.Param("identity"))
		if len(identity) != 64 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid prepared-window identity"})
			return
		}
		asset, err := h.assetSvc.LookupPreparedWindowAsset(c.Request.Context(), identity)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "prepared-window lookup failed"})
			return
		}
		if asset == nil {
			c.Status(http.StatusNotFound)
			return
		}
		c.JSON(http.StatusOK, gin.H{"asset_id": asset.AssetID, "sha256": asset.SHA256, "size_bytes": asset.SizeBytes})
	}
}

// RegisterPreparedWindow accepts worker-produced fragment bytes outside the
// final artifact/delivery protocol. Request and certificate are base64url JSON
// headers; the body is streamed as the MP4 blob and independently verified by
// AssetService before it becomes visible in the canonical asset registry.
func (h *Handler) RegisterPreparedWindow() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !h.authorizeWorker(c) {
			return
		}
		if h.assetSvc == nil || h.blobStore == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "asset service unavailable"})
			return
		}
		identity := strings.TrimSpace(c.Param("identity"))
		if len(identity) != 64 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid prepared-window identity"})
			return
		}
		decodeHeader := func(name string, target interface{}) error {
			raw, err := base64.RawURLEncoding.DecodeString(c.GetHeader(name))
			if err != nil {
				return fmt.Errorf("decode %s: %w", name, err)
			}
			return json.Unmarshal(raw, target)
		}
		var request contract.VideoPrepareWindowV1
		var certificate contract.VideoPrepareWindowCertificateV1
		if err := decodeHeader("X-Velox-Window-Request", &request); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid window request"})
			return
		}
		if err := decodeHeader("X-Velox-Window-Certificate", &certificate); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid window certificate"})
			return
		}
		computedIdentity, err := contract.VideoPrepareWindowCacheIdentity(request)
		if err != nil || computedIdentity != identity {
			c.JSON(http.StatusBadRequest, gin.H{"error": "window identity does not match request"})
			return
		}
		maxBytes := h.assetSvc.SecurityPolicy().MaxBytes
		if maxBytes <= 0 {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "prepared-window size policy unavailable"})
			return
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes+1)
		path, err := h.blobStore.StagingPath("assets", "prepared-window", ".mp4")
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "cannot stage prepared window"})
			return
		}
		defer h.blobStore.RemoveStaging(path)
		tmp, err := h.blobStore.OpenStagedWrite(path)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "cannot stage prepared window"})
			return
		}
		written, copyErr := io.Copy(tmp, c.Request.Body)
		closeErr := tmp.Close()
		if copyErr != nil || closeErr != nil || written <= 0 || written > maxBytes {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid prepared-window body"})
			return
		}
		asset, err := h.assetSvc.RegisterPreparedWindow(c.Request.Context(), path, request, certificate)
		if err != nil {
			log.Printf("[PREPARED_WINDOW] verification rejected identity=%s output_sha256=%s size_bytes=%d err=%v", identity, certificate.OutputSHA256, written, err)
			c.JSON(http.StatusUnprocessableEntity, gin.H{"error": "prepared-window verification failed"})
			return
		}
		c.JSON(http.StatusCreated, gin.H{"asset_id": asset.AssetID, "sha256": asset.SHA256, "size_bytes": asset.SizeBytes})
	}
}

type materializationCall struct {
	done  chan struct{}
	asset *voiceoverassets.Asset
	err   error
}

// NewHandler creates a new assets Handler.
func NewHandler(cfg *config.Config, tokenMgr *workersreg.TokenManager, assetSvc *voiceoverassets.AssetService, blobStore repository.BlobStore, driveSvcs ...*driveintegration.Service) *Handler {
	h := &Handler{
		tokenMgr:      tokenMgr,
		assetSvc:      assetSvc,
		blobStore:     blobStore,
		materializing: make(map[string]*materializationCall),
	}
	if len(driveSvcs) > 0 {
		h.driveSvc = driveSvcs[0]
	}
	return h
}

// ServeAsset serves canonical assets addressed by asset ID.
//
// assetSvc.Get(ctx, assetID) → local final blob or asset_sources resolver
func (h *Handler) ServeAsset() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !h.authorizeWorker(c) {
			return
		}

		assetID := strings.TrimSpace(c.Param("asset_id"))
		if assetID == "" || strings.ContainsAny(assetID, `/\`) || assetID != filepath.Base(assetID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid asset id"})
			return
		}

		if h.assetSvc == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "asset service unavailable"})
			return
		}
		expectedSHA256 := strings.ToLower(strings.TrimSpace(c.GetHeader("X-Velox-Expected-SHA256")))
		if expectedSHA256 == "" {
			expectedSHA256 = strings.ToLower(strings.TrimSpace(c.Query("expected_sha256")))
		}
		if expectedSHA256 != "" {
			if len(expectedSHA256) != 64 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid expected SHA-256"})
				return
			}
			if _, decodeErr := hex.DecodeString(expectedSHA256); decodeErr != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid expected SHA-256"})
				return
			}
		}

		asset, err := h.assetSvc.Get(c.Request.Context(), assetID)
		if err != nil {
			asset = nil
		}
		if asset != nil && expectedSHA256 != "" && !strings.EqualFold(asset.SHA256, expectedSHA256) {
			asset = nil
		}
		if asset != nil && h.blobStore != nil && asset.StorageKey != "" {
			file, openErr := h.blobStore.ReadFinal(asset.StorageKey)
			if openErr == nil {
				defer file.Close()
				info, statErr := file.Stat()
				if statErr != nil {
					c.JSON(http.StatusInternalServerError, gin.H{"error": "asset stat error"})
					return
				}
				contentType := strings.TrimSpace(asset.MimeType)
				if contentType == "" {
					contentType = "application/octet-stream"
				}
				c.Header("Content-Type", contentType)
				c.Header("Content-Length", fmt.Sprintf("%d", info.Size()))
				http.ServeContent(c.Writer, c.Request, filepath.Base(asset.StorageKey), info.ModTime(), file)
				return
			}
		}
		// Deferred provider IDs are materialized once into the verified local
		// registry. This removes repeated Drive downloads and coalesces the
		// first request when multiple workers ask for the same clip.
		if asset == nil {
			if deferredReference, refErr := voiceoverassets.DeferredDriveReference(assetID); refErr == nil {
				asset, err = h.materializeDeferred(c.Request.Context(), deferredReference, expectedSHA256)
				if err != nil {
					if errors.Is(err, voiceoverassets.ErrExpectedSHA256Mismatch) {
						c.JSON(http.StatusConflict, gin.H{"error": "Drive source content does not match the submitted plan; refresh its asset metadata"})
						return
					}
					// Preserve the streaming resolver fallback for transient cache or
					// persistence failures. The worker still verifies the plan SHA
					// before promoting downloaded bytes into its own cache.
					asset = nil
				}
				if asset != nil && h.serveLocal(c, asset) {
					return
				}
			}
		}

		source, resolveErr := h.assetSvc.ResolveExternalSource(c.Request.Context(), assetID)
		if resolveErr != nil || source == nil || source.Reader == nil {
			// Worker references for deferred Drive assets carry only the opaque
			// file ID at this HTTP boundary. If no local registry row exists,
			// materialize through the authenticated Drive resolver at execution
			// time; local assets remain the fast path above.
			source, resolveErr = h.assetSvc.ResolveDeferredDriveSource(c.Request.Context(), assetID)
		}
		if resolveErr != nil || source == nil || source.Reader == nil {
			c.JSON(http.StatusNotFound, gin.H{"error": "asset source unavailable"})
			return
		}
		defer source.Reader.Close()
		contentType := "application/octet-stream"
		if source.MIMEType != "" {
			contentType = source.MIMEType
		} else if asset != nil && asset.MimeType != "" {
			contentType = asset.MimeType
		}
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		c.Header("Content-Type", contentType)

		// External and Drive sources are staged in seekable temp files (see
		// the resolver implementations in internal/assets and
		// verifyExternalSource), so the same http.ServeContent used for local
		// final blobs can honor Range requests (206 Partial Content) here too
		// — enabling resumable and future parallel-chunked downloads for
		// Drive-backed assets. A non-seekable reader (a future streaming
		// resolver) degrades to the full-body copy without Range support.
		if seeker, ok := source.Reader.(io.ReadSeeker); ok {
			http.ServeContent(c.Writer, c.Request, source.SuggestedName, time.Time{}, seeker)
			return
		}
		if source.ExpectedSize > 0 {
			c.Header("Content-Length", fmt.Sprintf("%d", source.ExpectedSize))
		}
		_, _ = io.Copy(c.Writer, source.Reader)
	}
}

func (h *Handler) serveLocal(c *gin.Context, asset *voiceoverassets.Asset) bool {
	if asset == nil || h.blobStore == nil || asset.StorageKey == "" {
		return false
	}
	file, err := h.blobStore.ReadFinal(asset.StorageKey)
	if err != nil {
		return false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false
	}
	contentType := strings.TrimSpace(asset.MimeType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	c.Header("Content-Type", contentType)
	c.Header("Content-Length", fmt.Sprintf("%d", info.Size()))
	http.ServeContent(c.Writer, c.Request, filepath.Base(asset.StorageKey), info.ModTime(), file)
	return true
}

func (h *Handler) materializeDeferred(ctx context.Context, reference, expectedSHA256 string) (*voiceoverassets.Asset, error) {
	if existing, err := h.assetSvc.GetBySourceReference(ctx, reference); err == nil && existing != nil {
		if expectedSHA256 == "" || strings.EqualFold(existing.SHA256, expectedSHA256) {
			return existing, nil
		}
	}
	callKey := reference + "\x00" + strings.ToLower(strings.TrimSpace(expectedSHA256))
	h.materializeMu.Lock()
	if call, ok := h.materializing[callKey]; ok {
		h.materializeMu.Unlock()
		select {
		case <-call.done:
			return call.asset, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &materializationCall{done: make(chan struct{})}
	h.materializing[callKey] = call
	h.materializeMu.Unlock()
	call.asset, call.err = h.assetSvc.ResolveAndRegister(ctx, voiceoverassets.ResolveAssetCommand{
		Kind: "clip", Reference: reference, SourceType: "drive_deferred", ExpectedSHA256: expectedSHA256,
	})
	h.materializeMu.Lock()
	delete(h.materializing, callKey)
	close(call.done)
	h.materializeMu.Unlock()
	return call.asset, call.err
}

func (h *Handler) authorizeWorker(c *gin.Context) bool {
	token := workersreg.ExtractBearerToken(
		c.GetHeader("Authorization"),
		c.GetHeader("X-Worker-Token"),
		c.Query("token"),
	)
	if h.tokenMgr == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "worker authentication unavailable"})
		return false
	}
	if token == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "worker authentication required"})
		return false
	}
	if _, ok := h.tokenMgr.ValidateWorkerCommandToken(token); !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid worker token"})
		return false
	}
	return true
}

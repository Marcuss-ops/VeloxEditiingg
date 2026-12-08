package worker

import (
	"context"
	"net/url"
	"strings"

	"velox-shared/assetref"
	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"
	"velox-worker-agent/internal/downloader"
)

// handleAssetPrewarmMessage warms verified bytes in the canonical cache. It
// intentionally does not touch the future-asset scheduler or any job/task
// state. DownloadManager bounds concurrent transfers and coalesces duplicate
// content hashes with foreground work.
func (w *Worker) handleAssetPrewarmMessage(_ context.Context, msg controltransport.ControlMessage) {
	request, ok := msg.TypedPayload.(*pb.AssetPrewarm)
	if !ok || request == nil || len(request.GetAssets()) == 0 {
		w.logger.Warn("[PREWARM] rejected empty or untyped request")
		return
	}
	if len(request.GetAssets()) > 500 {
		w.logger.Warn("[PREWARM] rejected request=%s assets=%d limit=500", request.GetRequestId(), len(request.GetAssets()))
		return
	}
	for _, item := range request.GetAssets() {
		if item == nil {
			w.logger.Warn("[PREWARM] rejected request=%s with nil asset", request.GetRequestId())
			return
		}
		hash, err := assetref.ParseContentHash(item.GetSha256())
		if err != nil || item.GetSizeBytes() <= 0 || (strings.TrimSpace(item.GetDriveFileId()) == "" && strings.TrimSpace(item.GetSourceUri()) == "") {
			w.logger.Warn("[PREWARM] rejected request=%s asset sha=%q: sha256, positive size and a source locator are required", request.GetRequestId(), item.GetSha256())
			return
		}
		if raw := strings.TrimSpace(item.GetSourceUri()); raw != "" {
			parsed, parseErr := url.Parse(raw)
			if parseErr != nil || parsed.Scheme != "https" || parsed.Host == "" {
				w.logger.Warn("[PREWARM] rejected request=%s asset sha=%s: source_uri must be HTTPS", request.GetRequestId(), hash)
				return
			}
		}
	}

	for _, item := range request.GetAssets() {
		item := item
		go func() {
			hash, _ := assetref.ParseContentHash(item.GetSha256()) // validated above
			assetID := strings.TrimSpace(item.GetDriveFileId())
			if assetID == "" {
				assetID = "sha256:" + hash.String()
			}
			sourceURI := strings.TrimSpace(item.GetSourceUri())
			if sourceURI != "" {
				w.rememberSourceLocator(assetID, sourceURI)
			}
			role := downloader.RoleFromString(item.GetKind())
			if _, err := w.assetCacheResolver().Resolve(context.Background(), downloader.DownloadRequest{
				WorkerID:  w.config.WorkerID,
				AssetKey:  assetref.AssetKey("sha256:" + hash.String()),
				AssetID:   assetID,
				Role:      role,
				SHA256:    hash,
				SizeBytes: item.GetSizeBytes(),
				MIMEType:  item.GetMimeType(),
				Source:    "master_asset_bridge",
				SourceURI: sourceURI,
				Priority:  downloader.DefaultPriority,
			}); err != nil {
				w.logger.Warn("[PREWARM] request=%s asset=%s failed: %v", request.GetRequestId(), assetID, err)
				return
			}
			w.logger.Info("[PREWARM] request=%s asset=%s verified and cached", request.GetRequestId(), assetID)
		}()
	}
	w.logger.Info("[PREWARM] accepted request=%s assets=%d (cache-only)", request.GetRequestId(), len(request.GetAssets()))
}

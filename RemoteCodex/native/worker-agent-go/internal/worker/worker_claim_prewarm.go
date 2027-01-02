package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"
	"velox-shared/futureasset"
	"velox-worker-agent/internal/downloader"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/prefetch"
)

const (
	assetPrewarmWorkers      = 2
	assetPrewarmMaxWorkers   = 12
	assetPrewarmRequestLimit = 2
	assetPrewarmItemTimeout  = 20 * time.Minute
	assetPrewarmSendTimeout  = 5 * time.Second
)

type prewarmCertRun struct {
	done            chan struct{}
	certificateJSON string
	err             error
}

type assetPrewarmContextKey struct{}

func withAssetPrewarmContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, assetPrewarmContextKey{}, true)
}

func assetPrewarmFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	value, _ := ctx.Value(assetPrewarmContextKey{}).(bool)
	return value
}

// handleAssetPrewarmMessage warms verified bytes in the canonical cache. The
// fixed two-worker pool bounds speculative goroutines; foreground requests
// coalesce with these downloads and promote the shared transfer priority.
// When the Master includes the canonical source-certification request, this
// path runs the same artifact-free video.source.certify.v1 executor and
// returns its evidence over the existing prefetch lifecycle event channel.
func (w *Worker) handleAssetPrewarmMessage(ctx context.Context, msg controltransport.ControlMessage) {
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
		if err := validateAssetPrewarmItem(item); err != nil {
			w.logger.Warn("[PREWARM] rejected request=%s: %v", request.GetRequestId(), err)
			return
		}
	}

	if !w.reserveAssetPrewarmPool() {
		w.logger.Warn("[PREWARM] capacity full; rejecting request=%s assets=%d", request.GetRequestId(), len(request.GetAssets()))
		for _, item := range request.GetAssets() {
			w.sendAssetPrewarmResult(ctx, request.GetRequestId(), item, "asset_prewarm_failed", "prewarm_capacity_exceeded", "")
		}
		return
	}
	w.logger.Info("[PREWARM] accepted request=%s assets=%d max_concurrent=%d", request.GetRequestId(), len(request.GetAssets()), min(w.assetPrewarmConcurrency(), len(request.GetAssets())))
	go func() {
		defer w.releaseAssetPrewarmPool()
		w.runAssetPrewarmPool(ctx, request)
	}()
}

func (w *Worker) reserveAssetPrewarmPool() bool {
	w.prewarmPoolOnce.Do(func() { w.prewarmPoolSem = make(chan struct{}, assetPrewarmRequestLimit) })
	select {
	case w.prewarmPoolSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (w *Worker) releaseAssetPrewarmPool() { <-w.prewarmPoolSem }

func (w *Worker) assetPrewarmConcurrency() int {
	if w != nil && w.config != nil && w.config.AssetPrewarmConcurrency > 0 {
		return min(w.config.AssetPrewarmConcurrency, assetPrewarmMaxWorkers)
	}
	return assetPrewarmWorkers
}

func validateAssetPrewarmItem(item *pb.AssetPrewarmItem) error {
	if item == nil {
		return errors.New("nil asset item")
	}
	hash, err := assetref.ParseContentHash(item.GetSha256())
	if err != nil || item.GetSizeBytes() <= 0 || (strings.TrimSpace(item.GetDriveFileId()) == "" && strings.TrimSpace(item.GetSourceUri()) == "") {
		return fmt.Errorf("sha256, positive size and a source locator are required (sha=%q)", item.GetSha256())
	}
	if item.GetKind() != "video" && item.GetKind() != "image" && item.GetKind() != "audio" {
		return fmt.Errorf("unsupported asset kind %q", item.GetKind())
	}
	if raw := strings.TrimSpace(item.GetSourceUri()); raw != "" {
		parsed, parseErr := url.Parse(raw)
		if parseErr != nil || parsed.Scheme != "https" || parsed.Host == "" {
			return fmt.Errorf("source_uri must be HTTPS for sha=%s", hash)
		}
	}
	if raw := strings.TrimSpace(item.GetCertificationRequestJson()); raw != "" {
		if item.GetKind() != "video" {
			return errors.New("only video assets may request source certification")
		}
		var request contract.VideoSourceCertificationV1
		if err := json.Unmarshal([]byte(raw), &request); err != nil {
			return fmt.Errorf("invalid source certification request: %w", err)
		}
		if err := request.Validate(); err != nil {
			return fmt.Errorf("invalid source certification request: %w", err)
		}
		if request.Source.SHA256 != hash.String() || request.Source.SizeBytes != item.GetSizeBytes() {
			return errors.New("source certification request conflicts with prewarm content identity")
		}
		if item.GetDriveFileId() != "" && request.Source.DriveFileID != item.GetDriveFileId() {
			return errors.New("source certification request conflicts with Drive locator")
		}
	}
	return nil
}

func (w *Worker) runAssetPrewarmPool(parent context.Context, request *pb.AssetPrewarm) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	items := request.GetAssets()
	jobs := make(chan *pb.AssetPrewarmItem)
	concurrency := w.assetPrewarmConcurrency()
	workerCount := min(concurrency, len(items))
	w.prewarmSemOnce.Do(func() { w.prewarmSem = make(chan struct{}, concurrency) })
	var wg sync.WaitGroup
	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				select {
				case w.prewarmSem <- struct{}{}:
				case <-ctx.Done():
					return
				}
				itemCtx, itemCancel := context.WithTimeout(ctx, assetPrewarmItemTimeout)
				w.processAssetPrewarmItem(itemCtx, request.GetRequestId(), item)
				itemCancel()
				<-w.prewarmSem
			}
		}()
	}

dispatch:
	for _, item := range items {
		select {
		case jobs <- item:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
}

func (w *Worker) processAssetPrewarmItem(ctx context.Context, requestID string, item *pb.AssetPrewarmItem) {
	ctx = withAssetPrewarmContext(ctx)
	w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_started", "", "")
	assetID := strings.TrimSpace(item.GetDriveFileId())
	if assetID == "" {
		assetID = "sha256:" + strings.TrimSpace(item.GetSha256())
	}
	if item.GetSourceUri() != "" {
		w.rememberSourceLocator(assetID, item.GetSourceUri())
	}
	if raw := strings.TrimSpace(item.GetCertificationRequestJson()); raw != "" {
		var request contract.VideoSourceCertificationV1
		if err := json.Unmarshal([]byte(raw), &request); err != nil {
			w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_failed", "invalid certification request: "+err.Error(), "")
			return
		}
		certificateJSON, err := w.certifyPrewarmedVideo(ctx, requestID, item, request)
		if err != nil {
			w.logger.Warn("[PREWARM] request=%s asset=%s certification failed: %v", requestID, assetID, err)
			w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_failed", err.Error(), "")
			return
		}
		w.logger.Info("[PREWARM] request=%s asset=%s verified, cached and source-certified", requestID, assetID)
		w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_certified", "", certificateJSON)
		return
	}

	hash, _ := assetref.ParseContentHash(item.GetSha256())
	resolved, err := w.assetCacheResolver().Resolve(ctx, downloader.DownloadRequest{
		WorkerID:  w.config.WorkerID,
		AssetKey:  assetref.AssetKey("sha256:" + hash.String()),
		AssetID:   assetID,
		Role:      downloader.RoleFromString(item.GetKind()),
		SHA256:    hash,
		SizeBytes: item.GetSizeBytes(),
		MIMEType:  item.GetMimeType(),
		Source:    "master_asset_bridge",
		SourceURI: strings.TrimSpace(item.GetSourceUri()),
		Priority:  downloader.PrioritySpeculative,
	})
	if err != nil {
		w.logger.Warn("[PREWARM] request=%s asset=%s failed: %v", requestID, assetID, err)
		w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_failed", err.Error(), "")
		return
	}
	manifest := futureasset.AssetManifest{
		AssetKey: string(assetref.AssetKey("sha256:" + hash.String())), AssetID: assetID,
		SHA256: hash.String(), SizeBytes: item.GetSizeBytes(), MIMEType: item.GetMimeType(), Role: item.GetKind(),
	}
	media, err := prefetch.VerifyPreparedAssetMetadata(ctx, manifest, resolved)
	if err != nil {
		w.logger.Warn("[PREWARM] request=%s asset=%s media verification failed: %v", requestID, assetID, err)
		w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_failed", err.Error(), "")
		return
	}
	w.logger.Info("[PREWARM] request=%s asset=%s verified and cached", requestID, assetID)
	w.sendAssetPrewarmResult(ctx, requestID, item, "asset_prewarm_ready", "", "", &media)
}

func (w *Worker) certifyPrewarmedVideo(ctx context.Context, requestID string, item *pb.AssetPrewarmItem, request contract.VideoSourceCertificationV1) (string, error) {
	key := request.Source.SHA256 + ":" + request.OutputProfileRevision
	w.prewarmCertMu.Lock()
	if existing := w.prewarmCertRuns[key]; existing != nil {
		w.prewarmCertMu.Unlock()
		select {
		case <-existing.done:
			return existing.certificateJSON, existing.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	call := &prewarmCertRun{done: make(chan struct{})}
	if w.prewarmCertRuns == nil {
		w.prewarmCertRuns = make(map[string]*prewarmCertRun)
	}
	w.prewarmCertRuns[key] = call
	w.prewarmCertMu.Unlock()

	call.certificateJSON, call.err = w.runPrewarmedVideoCertification(ctx, requestID, item, request)
	w.prewarmCertMu.Lock()
	delete(w.prewarmCertRuns, key)
	close(call.done)
	w.prewarmCertMu.Unlock()
	return call.certificateJSON, call.err
}

func (w *Worker) runPrewarmedVideoCertification(ctx context.Context, requestID string, item *pb.AssetPrewarmItem, request contract.VideoSourceCertificationV1) (string, error) {
	if w.taskRunner == nil {
		return "", errors.New("video.source.certify.v1 task runner is unavailable")
	}
	runtimeAsset := map[string]interface{}{
		"asset_id": request.Source.AssetID, "asset_key": request.Source.AssetKey,
		"drive_file_id": item.GetDriveFileId(), "source_uri": item.GetSourceUri(),
		"source_sha256": item.GetSha256(), "size_bytes": item.GetSizeBytes(),
	}
	payload := map[string]interface{}{
		contract.VideoSourceCertificationPayloadKey: request,
		"runtime_assets": []interface{}{runtimeAsset},
	}
	bindings, err := w.resolveVideoSourceCertificationSource(ctx, payload)
	if err != nil {
		return "", err
	}
	if w.cpuTokens != nil {
		if err := w.cpuTokens.Acquire(ctx, 1); err != nil {
			return "", err
		}
		defer w.cpuTokens.Release(1)
	}
	spec := executor.TaskSpec{
		Version:    contract.VideoSourceCertificationVersion,
		JobID:      "asset-prewarm:" + requestID,
		ExecutorID: contract.VideoSourceCertificationExecutorID,
		Payload:    payload,
	}
	report, err := w.taskRunner.RunWithBindings(ctx, spec, bindings)
	if err != nil {
		return "", err
	}
	if report.Status != "succeeded" {
		return "", fmt.Errorf("%s: %s", report.ErrorCode, report.ErrorDetail)
	}
	for _, segment := range report.Segments {
		if segment.SourceType == contract.VideoSourceCertificationExecutorID && segment.Status == "succeeded" && strings.TrimSpace(segment.MetadataJSON) != "" {
			var certificate contract.VideoSourceCertificateV1
			if err := json.Unmarshal([]byte(segment.MetadataJSON), &certificate); err != nil || certificate.Validate() != nil || certificate.SHA256 != item.GetSha256() || certificate.SizeBytes != item.GetSizeBytes() || certificate.PreparationRevision != request.OutputProfileRevision {
				return "", errors.New("worker executor returned invalid video source certificate")
			}
			return segment.MetadataJSON, nil
		}
	}
	return "", errors.New("video.source.certify.v1 returned no certificate evidence")
}

func (w *Worker) sendAssetPrewarmResult(ctx context.Context, requestID string, item *pb.AssetPrewarmItem, eventType, reason, certificateJSON string, prepared ...*prefetch.PreparedAssetMetadata) {
	w.transportMu.RLock()
	transport := w.transport
	w.transportMu.RUnlock()
	if transport == nil {
		w.logger.Warn("[PREWARM] result unavailable request=%s: worker control transport is disconnected", requestID)
		return
	}
	hash, err := assetref.ParseContentHash(item.GetSha256())
	if err != nil {
		return
	}
	event := &pb.PrefetchLifecycleEvent{
		EventType: eventType, RequestId: requestID, WorkerId: w.config.WorkerID,
		AssetId: item.GetDriveFileId(), AssetSha256: hash.String(), AssetSizeBytes: item.GetSizeBytes(),
		OccurredAt: timestamppb.Now(), ErrorReason: reason, CertificateJson: certificateJSON,
		Origin: "asset_prewarm",
	}
	if len(prepared) > 0 && prepared[0] != nil {
		asset := *prepared[0]
		event.AssetId = asset.AssetID
		event.AssetRevision = asset.SHA256
		event.AssetKind = preparedAssetKind(asset)
		event.MediaFormat = asset.Format
		event.MediaCodec = asset.Codec
		event.MediaAudioCodec = asset.AudioCodec
		event.MediaAudioSampleRateHz = int32(asset.AudioSampleRateHz)
		event.MediaAudioChannels = int32(asset.AudioChannels)
		event.MediaAudioTrackCount = int32(asset.AudioTrackCount)
		event.MediaDurationUs = int64(asset.DurationSec * 1_000_000)
		event.MediaWidth = int32(asset.Width)
		event.MediaHeight = int32(asset.Height)
		event.MediaHasAudio = asset.HasAudio
		event.MediaHasVideo = asset.HasVideo
		event.MediaMetadataVerified = preparedAssetMediaVerified(asset)
		if event.MediaMetadataVerified {
			event.MediaVerificationStatus = "VERIFIED"
		} else if asset.FfprobeOK {
			event.MediaVerificationStatus = "REJECTED"
		} else {
			event.MediaVerificationStatus = "PENDING"
		}
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), assetPrewarmSendTimeout)
	defer cancel()
	if err := transport.Send(sendCtx, controltransport.NewTypedMessage(controltransport.MsgPrefetchLifecycleEvent, w.config.WorkerID, w.config.ProtocolVersion, event)); err != nil {
		w.logger.Warn("[PREWARM] failed to send result request=%s asset=%s: %v", requestID, event.GetAssetId(), err)
	}
}

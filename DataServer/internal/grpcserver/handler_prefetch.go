package grpcserver

import (
	"context"
	"fmt"
	"strings"
	"time"

	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"
	sharedfutureasset "velox-shared/futureasset"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// SendFutureAssetPlan delivers a complete worker-scoped plan through the
// canonical control stream. The caller owns placement and reservation policy;
// this method only validates the snapshot and queues the typed envelope.
// Workers without prefetch.plan.v1 are deliberately rejected so an older
// runtime never receives an unknown optimization message.
func (h *Handler) SendFutureAssetPlan(_ context.Context, plan sharedfutureasset.Plan) error {
	if err := plan.Validate(); err != nil {
		return err
	}
	sess := h.getSession(plan.WorkerID)
	if sess == nil {
		return fmt.Errorf("prefetch: worker %q has no active session", plan.WorkerID)
	}
	sess.capabilitiesMu.RLock()
	supported := sess.capabilities.Has(controltransport.CapabilityFutureAssetPrefetchV1)
	sess.capabilitiesMu.RUnlock()
	if !supported {
		return fmt.Errorf("prefetch: worker %q does not advertise %s", plan.WorkerID, controltransport.CapabilityFutureAssetPrefetchV1)
	}
	env := &pb.MasterToWorkerEnvelope{
		MessageId:       fmt.Sprintf("future-asset-plan-%s-%d", plan.WorkerID, time.Now().UnixNano()),
		WorkerId:        plan.WorkerID,
		SentAt:          timestamppb.Now(),
		ProtocolVersion: controltransport.ProtocolVersionCurrent,
		Msg:             &pb.MasterToWorkerEnvelope_FutureAssetPlan{FutureAssetPlan: plan.ToProto()},
	}
	if !safeSend(sess.sendCh, &outboundMessage{Envelope: env}) {
		return fmt.Errorf("prefetch: worker %q control stream is full or closed", plan.WorkerID)
	}
	return nil
}

// SendCancelPrefetch is the low-latency hint path. The subsequent full plan
// remains the reconciliation source of truth if this message is lost.
func (h *Handler) SendCancelPrefetch(_ context.Context, workerID string, cancel *pb.CancelPrefetch) error {
	if cancel == nil || cancel.GetJobId() == "" || cancel.GetReservationId() == "" {
		return fmt.Errorf("prefetch: cancel requires job_id and reservation_id")
	}
	sess := h.getSession(workerID)
	if sess == nil {
		return fmt.Errorf("prefetch: worker %q has no active session", workerID)
	}
	sess.capabilitiesMu.RLock()
	supported := sess.capabilities.Has(controltransport.CapabilityFutureAssetPrefetchV1)
	sess.capabilitiesMu.RUnlock()
	if !supported {
		return fmt.Errorf("prefetch: worker %q does not advertise %s", workerID, controltransport.CapabilityFutureAssetPrefetchV1)
	}
	env := &pb.MasterToWorkerEnvelope{
		MessageId:       fmt.Sprintf("cancel-prefetch-%s-%s-%d", workerID, cancel.GetJobId(), time.Now().UnixNano()),
		WorkerId:        workerID,
		SentAt:          timestamppb.Now(),
		ProtocolVersion: controltransport.ProtocolVersionCurrent,
		Msg:             &pb.MasterToWorkerEnvelope_CancelPrefetch{CancelPrefetch: cancel},
	}
	if !safeSend(sess.sendCh, &outboundMessage{Envelope: env}) {
		return fmt.Errorf("prefetch: worker %q control stream is full or closed", workerID)
	}
	return nil
}

// SendAssetPrewarm queues an independent cache-only request. It is not a
// FutureAssetPlan snapshot and therefore cannot remove or reprioritize any
// existing job reservation on the worker.
func (h *Handler) SendAssetPrewarm(ctx context.Context, workerID, requestID string, assets []controltransport.AssetPrewarmAsset) error {
	if strings.TrimSpace(workerID) == "" || strings.TrimSpace(requestID) == "" || len(assets) == 0 || len(assets) > 500 {
		return fmt.Errorf("prewarm: worker_id, request_id and 1..500 assets are required")
	}
	sess := h.getSession(workerID)
	if sess == nil {
		return fmt.Errorf("prewarm: worker %q has no active session", workerID)
	}
	sess.capabilitiesMu.RLock()
	supported := sess.capabilities.Has(controltransport.CapabilityAssetPrewarmV1)
	sess.capabilitiesMu.RUnlock()
	if !supported {
		return fmt.Errorf("prewarm: worker %q does not advertise %s", workerID, controltransport.CapabilityAssetPrewarmV1)
	}
	wire := &pb.AssetPrewarm{RequestId: requestID, Assets: make([]*pb.AssetPrewarmItem, 0, len(assets))}
	for _, asset := range assets {
		wire.Assets = append(wire.Assets, &pb.AssetPrewarmItem{
			Sha256: asset.SHA256, DriveFileId: asset.DriveFileID, SourceUri: asset.SourceURI,
			SizeBytes: asset.SizeBytes, Kind: asset.Kind, MimeType: asset.MIMEType,
			CertificationRequestJson: asset.CertificationRequestJSON,
		})
	}
	env := &pb.MasterToWorkerEnvelope{
		MessageId: "asset-prewarm-" + requestID, WorkerId: workerID,
		SentAt: timestamppb.Now(), ProtocolVersion: controltransport.ProtocolVersionCurrent,
		Msg: &pb.MasterToWorkerEnvelope_AssetPrewarm{AssetPrewarm: wire},
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !safeSend(sess.sendCh, &outboundMessage{Envelope: env}) {
		return fmt.Errorf("prewarm: worker %q control stream is full or closed", workerID)
	}
	return nil
}

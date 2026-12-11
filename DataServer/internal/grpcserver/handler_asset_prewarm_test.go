package grpcserver

import (
	"context"
	"testing"

	"velox-shared/controltransport"
	"velox-shared/controltransport/pb"
)

func TestSendAssetPrewarmQueuesIndependentCacheOnlyMessage(t *testing.T) {
	sess := &workerSession{
		workerID:  "worker-a",
		sessionID: "session-a",
		sendCh:    make(chan *outboundMessage, 1),
	}
	sess.capabilities = controltransport.CapabilitySet{controltransport.CapabilityAssetPrewarmV1}
	h := &Handler{
		sessions:       map[string]*workerSession{"session-a": sess},
		workerSessions: map[string]string{"worker-a": "session-a"},
	}
	err := h.SendAssetPrewarm(context.Background(), "worker-a", "warm-1", []controltransport.AssetPrewarmAsset{{
		SHA256:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		DriveFileID: "drive-file-a", SizeBytes: 1234, Kind: "video",
	}})
	if err != nil {
		t.Fatalf("SendAssetPrewarm: %v", err)
	}
	out := <-sess.sendCh
	message, ok := out.Envelope.GetMsg().(*pb.MasterToWorkerEnvelope_AssetPrewarm)
	if !ok || message.AssetPrewarm.GetRequestId() != "warm-1" || len(message.AssetPrewarm.GetAssets()) != 1 {
		t.Fatalf("queued message = %#v", out.Envelope.GetMsg())
	}
}

func TestSendAssetPrewarmRequiresWorkerCapability(t *testing.T) {
	sess := &workerSession{workerID: "worker-a", sessionID: "session-a", sendCh: make(chan *outboundMessage, 1)}
	h := &Handler{
		sessions:       map[string]*workerSession{"session-a": sess},
		workerSessions: map[string]string{"worker-a": "session-a"},
	}
	err := h.SendAssetPrewarm(context.Background(), "worker-a", "warm-1", []controltransport.AssetPrewarmAsset{{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", DriveFileID: "drive-a", SizeBytes: 1, Kind: "video"}})
	if err == nil {
		t.Fatal("expected capability error")
	}
	if len(sess.sendCh) != 0 {
		t.Fatal("unsupported worker received prewarm message")
	}
}

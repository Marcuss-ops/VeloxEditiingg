package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"velox-shared/controltransport"
	"velox-shared/controltransport/pb"
)

type blockedSendStream struct {
	pb.WorkerControl_StreamClient
	ctx     context.Context
	started chan struct{}
}

func (s *blockedSendStream) Send(*pb.WorkerToMasterEnvelope) error {
	close(s.started)
	<-s.ctx.Done()
	return s.ctx.Err()
}

func (s *blockedSendStream) Recv() (*pb.MasterToWorkerEnvelope, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func newBlockedSendTransport(t *testing.T) (*GRPCStreamTransport, *blockedSendStream) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream := &blockedSendStream{ctx: ctx, started: make(chan struct{})}
	transport := NewGRPCStreamTransport("", "worker")
	transport.stream = stream
	transport.streamCancel = cancel
	return transport, stream
}

func TestGRPCStreamTransport_CancelQueuedAndActiveSend(t *testing.T) {
	transport, stream := newBlockedSendTransport(t)
	activeCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	active := make(chan error, 1)
	go func() { active <- transport.Send(activeCtx, controltransport.ControlMessage{}) }()
	select {
	case <-stream.started:
	case <-time.After(time.Second):
		t.Fatal("active send did not reach the stream")
	}

	queuedCtx, cancelQueued := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelQueued()
	queued := make(chan error, 1)
	go func() { queued <- transport.Send(queuedCtx, controltransport.ControlMessage{}) }()
	select {
	case err := <-queued:
		if !errors.Is(err, context.DeadlineExceeded) || stream.ctx.Err() != nil {
			t.Fatalf("queued send error=%v stream error=%v", err, stream.ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("queued send ignored its deadline")
	}

	cancel()
	select {
	case err := <-active:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("active send error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("active send ignored cancellation")
	}
}

func TestGRPCStreamTransport_CloseAbortsBlockedSend(t *testing.T) {
	transport, stream := newBlockedSendTransport(t)
	sent := make(chan error, 1)
	go func() { sent <- transport.Send(context.Background(), controltransport.ControlMessage{}) }()
	select {
	case <-stream.started:
	case <-time.After(time.Second):
		t.Fatal("active send did not reach the stream")
	}

	closed := make(chan error, 1)
	go func() { closed <- transport.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("close did not interrupt the blocked send")
	}
	select {
	case err := <-sent:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("active send error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("send is still blocked after close")
	}
}

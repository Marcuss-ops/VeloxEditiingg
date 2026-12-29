// Package transport — gRPC bidirectional stream transport for worker↔master.
// grpc_stream.go provides GRPCStreamTransport that satisfies ControlTransport
// via a single bidirectional gRPC stream using typed protobuf envelopes.
// Uses WorkerToMasterEnvelope / MasterToWorkerEnvelope with typed oneof messages
// (TaskAccepted, TaskRejected, Heartbeat, etc.) instead of generic Struct payloads.
//
// The typed proto ↔ ControlMessage conversions (helloToEnvelope /
// messageToEnvelope / envelopeToMessage) live in the sibling file
// grpc_stream_convert.go.
package transport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// transportState represents the gRPC stream connection state.
type transportState int

const (
	stateDisconnected transportState = iota
	stateConnecting
	stateReady
)

const defaultConnectTimeout = 15 * time.Second
const defaultSendTimeout = 15 * time.Second

// GRPCStreamTransport implements ControlTransport via a gRPC bidirectional stream.
// The worker opens a single gRPC connection, authenticates with Hello/HelloAck
// handshake, then exchanges typed messages over the persistent stream.
type GRPCStreamTransport struct {
	grpcURL  string
	workerID string
	// connectTimeout bounds only the Hello/HelloAck handshake. The established
	// stream continues to use the caller's session context.
	connectTimeout time.Duration
	// sendTimeout bounds each control-plane write. A gRPC stream Send can block
	// under flow control; without this deadline one blocked TaskAccepted can
	// also starve heartbeats and leave the worker looking connected forever.
	sendTimeout time.Duration

	// mTLS configuration (Phase 7). If nil, insecure transport is used.
	tlsConfig *tls.Config

	mu           sync.Mutex
	conn         *grpc.ClientConn
	stream       grpc.BidiStreamingClient[pb.WorkerToMasterEnvelope, pb.MasterToWorkerEnvelope]
	sessionID    string
	state        transportState
	closed       bool
	closeCh      chan struct{}
	streamCancel context.CancelFunc
	recvDone     chan struct{}
	recvCh       chan controltransport.ControlMessage
	errCh        chan error
	recvStarted  bool
	msgSeq       int64
	sendSlot     chan struct{}
}

// NewGRPCStreamTransport creates a new gRPC stream transport.
func NewGRPCStreamTransport(grpcURL, workerID string) *GRPCStreamTransport {
	return &GRPCStreamTransport{
		grpcURL:        grpcURL,
		workerID:       workerID,
		connectTimeout: defaultConnectTimeout,
		sendTimeout:    defaultSendTimeout,
		state:          stateDisconnected,
		closeCh:        make(chan struct{}),
		recvDone:       make(chan struct{}),
		recvCh:         make(chan controltransport.ControlMessage, 64),
		errCh:          make(chan error, 1),
		sendSlot:       make(chan struct{}, 1),
	}
}

// WithTLS configures mTLS credentials from cert, key, and CA file paths.
func (t *GRPCStreamTransport) WithTLS(certFile, keyFile, caFile string) error {
	if certFile == "" || keyFile == "" || caFile == "" {
		return fmt.Errorf("tls cert, key, and ca files are required")
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return fmt.Errorf("load client cert/key: %w", err)
	}

	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return fmt.Errorf("read ca file: %w", err)
	}

	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("failed to parse CA certificate")
	}

	t.tlsConfig = &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      certPool,
		MinVersion:   tls.VersionTLS12,
	}
	return nil
}

// Connect establishes a gRPC connection and completes the Hello/HelloAck handshake.
func (t *GRPCStreamTransport) Connect(ctx context.Context, hello controltransport.WorkerHello) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return controltransport.ErrTransportClosed
	}
	if t.state != stateDisconnected {
		t.mu.Unlock()
		return fmt.Errorf("grpc transport: connection already started")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	connectTimeout := t.connectTimeout
	if connectTimeout <= 0 {
		connectTimeout = defaultConnectTimeout
	}
	handshakeCtx, handshakeCancel := context.WithTimeout(streamCtx, connectTimeout)
	stopHandshakeCancel := context.AfterFunc(handshakeCtx, cancel)
	t.streamCancel = cancel
	t.state = stateConnecting
	t.mu.Unlock()

	var conn *grpc.ClientConn
	ready := false
	defer func() {
		handshakeCancel()
		if ready {
			return
		}
		cancel()
		if conn != nil {
			_ = conn.Close()
		}
		t.mu.Lock()
		t.state = stateDisconnected
		t.streamCancel = nil
		t.mu.Unlock()
	}()

	var transportCreds grpc.DialOption
	if t.tlsConfig != nil {
		transportCreds = grpc.WithTransportCredentials(credentials.NewTLS(t.tlsConfig))
	} else {
		transportCreds = grpc.WithTransportCredentials(insecure.NewCredentials())
	}

	// Scorecard v2 / Step 18: add OpenTelemetry gRPC client stats
	// handler so the worker automatically propagates W3C trace context
	// (traceparent) in gRPC metadata to the master.
	otelHandler := otelgrpc.NewClientHandler()

	var err error
	conn, err = grpc.DialContext(streamCtx, t.grpcURL, transportCreds, grpc.WithStatsHandler(otelHandler))
	if err != nil {
		return fmt.Errorf("grpc transport: dial %s: %w", t.grpcURL, err)
	}

	stream, err := pb.NewWorkerControlClient(conn).Stream(streamCtx)
	if err != nil {
		return fmt.Errorf("grpc transport: open stream: %w", err)
	}

	if err := stream.Send(t.helloToEnvelope(hello)); err != nil {
		return fmt.Errorf("grpc transport: send hello: %w", err)
	}

	resp, err := stream.Recv()
	if err != nil {
		if handshakeErr := handshakeCtx.Err(); handshakeErr != nil {
			return fmt.Errorf("grpc transport: recv hello_ack: %w", handshakeErr)
		}
		// Anti-collision gate (RW-PROD-005 §3 anti-collision invariant):
		// when the master rejects the incoming Hello with codes.AlreadyExists
		// because CheckActiveSessionCollision detected an existing ACTIVE
		// session for this worker_id with a different token_hash, surface
		// the typed sentinel ErrWorkerIDCollision so the caller (worker
		// Start loop in worker_lifecycle.go) can detect via errors.Is and
		// trigger the loud exit-17 path. Wrapping (not replacing) preserves
		// the original gRPC status error for ops log context (peer IP,
		// transport-level diagnostic).
		if status.Code(err) == codes.AlreadyExists {
			return fmt.Errorf("grpc transport: recv hello_ack: %w: %w", controltransport.ErrWorkerIDCollision, err)
		}
		return fmt.Errorf("grpc transport: recv hello_ack: %w", err)
	}

	if resp.GetHelloAck() == nil {
		return fmt.Errorf("grpc transport: expected hello_ack, got %T", resp.Msg)
	}
	if err := handshakeCtx.Err(); err != nil {
		return fmt.Errorf("grpc transport: hello handshake: %w", err)
	}
	// The timeout exists only to protect connection setup. Stop its callback
	// before cancelling the timer context so the established stream stays live.
	if !stopHandshakeCancel() {
		if err := handshakeCtx.Err(); err != nil {
			return fmt.Errorf("grpc transport: hello handshake: %w", err)
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return controltransport.ErrTransportClosed
	}
	t.conn = conn
	t.stream = stream
	t.sessionID = resp.SessionId
	t.state = stateReady
	ready = true

	return nil
}

// Receive returns the message channel (master→worker) and an error channel.
func (t *GRPCStreamTransport) Receive(ctx context.Context) (<-chan controltransport.ControlMessage, <-chan error, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, nil, controltransport.ErrTransportClosed
	}
	if t.stream == nil {
		return nil, nil, controltransport.ErrNotConnected
	}
	if !t.recvStarted {
		t.recvStarted = true
		go t.recvLoop()
	}
	return t.recvCh, t.errCh, nil
}

func (t *GRPCStreamTransport) closeReceive() {
	close(t.errCh)
	close(t.recvCh)
	close(t.recvDone)
}

// recvLoop reads typed MasterToWorkerEnvelope messages and converts to ControlMessage.
func (t *GRPCStreamTransport) recvLoop() {
	defer t.closeReceive()

	for {
		env, err := t.stream.Recv()
		if err != nil {
			select {
			case <-t.closeCh:
			default:
				log.Printf("[GRPC-TRANSPORT] recvLoop error for worker %s: %v", t.workerID, err)
				t.errCh <- err
			}
			return
		}
		switch env.Msg.(type) {
		case *pb.MasterToWorkerEnvelope_TaskOffer:
			log.Printf("[GRPC-TRANSPORT] recvLoop received TaskOffer for worker %s: msg=%s session=%s",
				t.workerID, env.MessageId, env.SessionId)
		case *pb.MasterToWorkerEnvelope_TaskLeaseGranted:
			log.Printf("[GRPC-TRANSPORT] recvLoop received TaskLeaseGranted for worker %s: msg=%s session=%s",
				t.workerID, env.MessageId, env.SessionId)
		}

		msg := t.envelopeToMessage(env)

		select {
		case t.recvCh <- msg:
		case <-t.closeCh:
			// Drain the stream until the server handles Goodbye or the close deadline expires.
		}
	}
}

// Send transmits a ControlMessage over the gRPC stream.
// The ControlMessage.TypedPayload contains a typed proto message (e.g. *pb.TaskAccepted)
// that messageToEnvelope wraps in a WorkerToMasterEnvelope.
func (t *GRPCStreamTransport) Send(ctx context.Context, msg controltransport.ControlMessage) error {
	sendTimeout := t.sendTimeout
	if sendTimeout <= 0 {
		sendTimeout = defaultSendTimeout
	}
	sendCtx, cancelSend := context.WithTimeout(ctx, sendTimeout)
	defer cancelSend()
	ctx = sendCtx

	waitStarted := time.Now()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.closeCh:
		return controltransport.ErrTransportClosed
	case t.sendSlot <- struct{}{}:
	}
	slotWait := time.Since(waitStarted)
	defer func() { <-t.sendSlot }()

	t.mu.Lock()
	closed := t.closed
	stream, cancel := t.stream, t.streamCancel
	t.mu.Unlock()
	if closed {
		return controltransport.ErrTransportClosed
	}
	if stream == nil {
		return controltransport.ErrNotConnected
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// gRPC Send uses the stream context. A timed-out in-flight write
	// invalidates the stream so the worker can reconnect and replay.
	stop := context.AfterFunc(ctx, cancel)
	sendStarted := time.Now()
	err := stream.Send(t.messageToEnvelope(msg))
	sendTime := time.Since(sendStarted)
	if slotWait >= time.Second || sendTime >= time.Second {
		log.Printf("[GRPC-TRANSPORT] slow send for worker %s: type=%s slot_wait_ms=%d stream_send_ms=%d",
			t.workerID, msg.Type, slotWait.Milliseconds(), sendTime.Milliseconds())
	}
	if !stop() {
		return ctx.Err()
	}
	return err
}

// Close gracefully terminates the gRPC stream and connection.
func (t *GRPCStreamTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.state = stateDisconnected
	close(t.closeCh)
	stream, cancel, conn := t.stream, t.streamCancel, t.conn
	if !t.recvStarted {
		if stream == nil {
			t.closeReceive()
		} else {
			go t.recvLoop()
		}
	}
	t.mu.Unlock()

	if cancel != nil {
		defer cancel()
	}
	if conn != nil {
		defer conn.Close()
	}
	if stream == nil {
		return nil
	}

	ctx, stopWaiting := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopWaiting()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	select {
	case t.sendSlot <- struct{}{}:
		defer func() { <-t.sendSlot }()
	case <-ctx.Done():
		return nil
	}
	if ctx.Err() != nil {
		return nil
	}
	goodbye := &pb.WorkerToMasterEnvelope{
		MessageId:       fmt.Sprintf("goodbye-%s-%d", t.workerID, time.Now().UnixNano()),
		WorkerId:        t.workerID,
		ProtocolVersion: controltransport.ProtocolVersionCurrent,
		SentAt:          timestamppb.Now(),
		Msg:             &pb.WorkerToMasterEnvelope_Goodbye{Goodbye: &pb.Goodbye{}},
	}
	if err := stream.Send(goodbye); err != nil {
		return nil
	}
	_ = stream.CloseSend()
	select {
	case <-t.recvDone:
	case <-ctx.Done():
	}
	return nil
}

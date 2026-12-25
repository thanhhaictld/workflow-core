package clients

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/clients/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

const streamTimeout = 5 * time.Second

type GRPC struct {
	conn        *grpc.ClientConn
	token       string
	topologyKey string
}

func NewGRPC(address string, cfg *tls.Config, token, topologyKey string) (*GRPC, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20), grpc.MaxCallSendMsgSize(8<<20)))
	if err != nil {
		return nil, err
	}
	return &GRPC{conn: conn, token: token, topologyKey: topologyKey}, nil
}

func (c *GRPC) Close() error { return c.conn.Close() }

type Session struct {
	ctx       context.Context
	cancel    context.CancelFunc
	control   wire.WorkerTransport_ControlClient
	execution wire.WorkerTransport_ExecutionClient
	Frames    <-chan *wire.Frame
	sendMu    sync.Mutex
	pending   sync.Map // correlation -> buffered reply channel
}

// Attach binds both streams to one Hub session within the same handshake window.
func (c *GRPC) Attach(ctx context.Context, registration Registration) (*Session, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.token)
	if c.topologyKey != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-wfc-processor-topology-key", c.topologyKey)
	}
	ctx, cancel := context.WithCancel(ctx)
	attached := false
	defer func() {
		if !attached {
			cancel()
		}
	}()
	handshake := time.AfterFunc(streamTimeout, cancel)
	defer handshake.Stop()
	stub := wire.NewWorkerTransportClient(c.conn)
	control, err := stub.Control(ctx)
	if err != nil {
		return nil, err
	}
	registration.ProcessorID = newID()
	if err := sendFrame(control.Send, "register-distributed", "", "", registration); err != nil {
		return nil, err
	}
	ready, err := control.Recv()
	if err != nil {
		return nil, err
	}
	var id Identity
	if ready.Kind != "ready" || json.Unmarshal(ready.Payload, &id) != nil || id.SessionID == "" {
		return nil, fmt.Errorf("invalid control handshake")
	}
	execution, err := stub.Execution(ctx)
	if err != nil {
		return nil, err
	}
	if err := sendFrame(execution.Send, "attach", "", "", id); err != nil {
		return nil, err
	}
	ready, err = execution.Recv()
	if err != nil {
		return nil, err
	}
	var identity Identity
	if ready.Kind != "ready" || json.Unmarshal(ready.Payload, &identity) != nil || identity != id {
		return nil, fmt.Errorf("invalid execution handshake")
	}
	handshake.Stop()
	attached = true
	s := &Session{
		ctx: ctx, cancel: cancel, control: control, execution: execution,
		Frames: receive(ctx, cancel, control.Recv, 8),
	}
	go s.readReplies()
	return s, nil
}

func (s *Session) Close()                { s.cancel() }
func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }
func (s *Session) Err() error            { return s.ctx.Err() }

func (s *Session) Offer(grants []Recovery) error {
	timeout := time.AfterFunc(streamTimeout, s.cancel)
	defer timeout.Stop()
	return sendFrame(s.control.Send, "distributed-grants", "", "", grants)
}

type Reply struct {
	Status  int
	Payload []byte
}

// Execute sends one operation and waits for its correlated reply.
func (s *Session) Execute(kind, id string, body any) (Reply, error) {
	correlation := newID()
	replies := make(chan *wire.Frame, 1)
	s.pending.Store(correlation, replies)
	defer s.pending.Delete(correlation)
	timeout := time.AfterFunc(streamTimeout, s.cancel)
	defer timeout.Stop()
	// gRPC permits one writer per stream. Release it before waiting for the ACK.
	s.sendMu.Lock()
	err := sendFrame(s.execution.Send, kind, id, correlation, body)
	s.sendMu.Unlock()
	if err != nil {
		s.cancel()
		return Reply{}, err
	}
	select {
	case <-s.ctx.Done():
		return Reply{}, s.ctx.Err()
	case reply := <-replies:
		return Reply{Status: int(reply.Status), Payload: reply.Payload}, nil
	}
}

func (s *Session) readReplies() {
	defer s.cancel()
	for {
		frame, err := s.execution.Recv()
		if err != nil || frame.Kind != "reply" {
			return
		}
		ch, ok := s.pending.LoadAndDelete(frame.Correlation)
		if !ok {
			return // Unknown or duplicate ACK invalidates the stream.
		}
		ch.(chan *wire.Frame) <- frame
	}
}

func receive(ctx context.Context, cancel context.CancelFunc, recv func() (*wire.Frame, error), size int) <-chan *wire.Frame {
	frames := make(chan *wire.Frame, size)
	go func() {
		defer cancel()
		for {
			frame, err := recv()
			if err != nil {
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	return frames
}

func sendFrame(send func(*wire.Frame) error, kind, id, correlation string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return send(&wire.Frame{Kind: kind, ResourceId: id, Correlation: correlation, Payload: payload})
}

func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 15) | 64
	b[8] = (b[8] & 63) | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

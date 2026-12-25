package clients

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/clients/wire"
)

type executionStream struct {
	wire.WorkerTransport_ExecutionClient
	sent, replies chan *wire.Frame
}

func (e *executionStream) Send(f *wire.Frame) error { e.sent <- f; return nil }
func (e *executionStream) Recv() (*wire.Frame, error) {
	f, ok := <-e.replies
	if !ok {
		return nil, io.EOF
	}
	return f, nil
}

func TestConcurrentExecutionReplies(t *testing.T) {
	for _, drop := range []bool{false, true} {
		t.Run(fmt.Sprintf("disconnect=%t", drop), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stream := &executionStream{sent: make(chan *wire.Frame, 8), replies: make(chan *wire.Frame, 8)}
			s := &Session{ctx: ctx, cancel: cancel, execution: stream}
			go s.readReplies()
			done := make(chan error, 8)
			for i := range 8 {
				go func() {
					id := fmt.Sprint(i)
					reply, err := s.Execute("runtime", id, nil)
					if drop && err == nil {
						done <- fmt.Errorf("expected disconnect")
						return
					}
					if !drop && (err != nil || string(reply.Payload) != id) {
						done <- fmt.Errorf("id %s received %q, %v", id, reply.Payload, err)
						return
					}
					done <- nil
				}()
			}
			var sent []*wire.Frame
			for range 8 {
				select {
				case f := <-stream.sent:
					sent = append(sent, f)
				case <-ctx.Done():
					t.Fatal("requests did not overlap")
				}
			}
			if drop {
				close(stream.replies)
			} else {
				defer close(stream.replies)
				for i := len(sent) - 1; i >= 0; i-- {
					f := sent[i]
					stream.replies <- &wire.Frame{Kind: "reply", Correlation: f.Correlation, Payload: []byte(f.ResourceId)}
				}
			}
			for range 8 {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
			if ctx.Err() == context.DeadlineExceeded {
				t.Fatal("waiting calls timed out")
			}
		})
	}
}

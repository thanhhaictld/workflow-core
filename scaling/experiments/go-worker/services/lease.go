package services

import (
	"context"
	"net/http"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

// The Hub heartbeat grants 45 seconds from the server write. Measure from
// before the request so latency cannot extend our local execution window.
const renewalWindow = 44 * time.Second

func pause(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func transient(code int, err error) bool {
	return err != nil || code >= 500 || code == http.StatusRequestTimeout || code == http.StatusTooManyRequests
}

func (w *Worker) awaitRetirement(ctx context.Context, pending clients.Recovery) {
	w.log.Printf("waiting for retirement of %s", pending.Owner())
	for ctx.Err() == nil {
		var retired bool
		code, err := w.rest.Request(ctx, http.MethodPost, "/api/hub/workers/multiplexed-push/retired", pending, &retired)
		if err == nil && code == http.StatusOK && retired {
			return
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

// leaseContext keeps renewing independently of stream lifetime. A transport
// failure is ambiguous, while a rejected heartbeat or elapsed deadline fences work.
func (w *Worker) leaseContext(ctx context.Context, t model.Task, owner string, interval time.Duration) (context.Context, func()) {
	work, cancel := context.WithCancel(ctx)
	deadline := time.AfterFunc(time.Until(t.LeaseUntil)-time.Second, cancel)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer deadline.Stop()
		delay := interval
		for pause(work, delay) {
			started := time.Now()
			code, err := w.rest.Post(work, "/api/hub/tasks/"+t.ID+"/heartbeat", map[string]any{"workerId": owner, "epoch": t.Epoch})
			switch {
			case err == nil && code == http.StatusNoContent:
				deadline.Reset(time.Until(started.Add(renewalWindow)))
				delay = interval
			case transient(code, err):
				delay = 250 * time.Millisecond
			default:
				cancel()
				return
			}
		}
	}()
	return work, func() { cancel(); <-stopped }
}

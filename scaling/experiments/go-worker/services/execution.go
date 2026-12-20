package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

type operation func(kind, id string, body any) (clients.Reply, error)

func (w *Worker) process(ctx context.Context, t model.Task, pending clients.Recovery, send operation) error {
	owner := pending.Owner()
	work, stop := w.leaseContext(ctx, t, owner, 10*time.Second)
	defer stop()
	if err := work.Err(); err != nil {
		return err
	}
	kind, id, path := "complete", t.ID, "/api/hub/tasks/"+t.ID+"/complete"
	var body any
	var verifyReplay bool
	if pending.Grant.Kind == clients.WorkflowTask {
		var err error
		kind, id, path = "commit", t.WorkflowID, "/api/hub/workflows/"+t.WorkflowID+"/native-commits"
		body, err = w.workflowCommit(work, t, owner, send)
		if err != nil {
			return err
		}
	} else {
		activity, err := w.activityFor(t)
		if err != nil {
			return err
		}
		result, err := activity.Handle(work, t)
		if err != nil {
			return err
		}
		body = map[string]any{"workerId": owner, "epoch": t.Epoch, "result": result}
		verifyReplay = activity.VerifyCompletionReplay
	}
	if err := work.Err(); err != nil {
		return err
	}
	frozen, err := json.Marshal(body)
	if err != nil {
		return err
	}
	reply, err := send(kind, id, json.RawMessage(frozen))
	if err == nil && reply.Status >= 200 && reply.Status < 300 {
		if verifyReplay {
			replay, err := send(kind, id, json.RawMessage(frozen))
			if err != nil {
				return err
			}
			if replay.Status < 200 || replay.Status >= 300 {
				return fmt.Errorf("completion replay rejected: %d", replay.Status)
			}
			w.log.Printf("replayed completion for %s", t.ID)
		}
		w.log.Printf("completed %s epoch=%d over gRPC", t.ID, t.Epoch)
		return nil
	}
	if err == nil && !transient(reply.Status, nil) {
		return fmt.Errorf("%s rejected: %d", kind, reply.Status)
	}
	// Replay once even if heartbeat raced with the commit and reported loss.
	// The Hub may still return the exact durable receipt for an accepted result.
	return w.replay(ctx, work, kind, path, frozen)
}

func (w *Worker) replay(ctx, work context.Context, kind, path string, frozen json.RawMessage) error {
	recoveryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		code, err := w.rest.Post(recoveryCtx, path, frozen)
		if err == nil && code >= 200 && code < 300 {
			return fmt.Errorf("%s recovered over REST", kind)
		}
		if !transient(code, err) || recoveryCtx.Err() != nil || !pause(work, 250*time.Millisecond) {
			return fmt.Errorf("%s recovery ended: %d %v", kind, code, err)
		}
	}
}

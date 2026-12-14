package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errReconnect = errors.New("worker streams need a new session")

type recoveryState struct {
	pending *recovery
}

func supervise(ctx context.Context, runSession func(context.Context, *recoveryState) error) error {
	progress := &recoveryState{}
	for delay := 250 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		err := runSession(ctx, progress)
		if err == nil || ctx.Err() != nil || !recoverableSession(err) {
			return err
		}
		// The old control and execution streams were closed by runSession.
		// The next session must reconcile any unresolved grant before opening.
		log.Print(err)
		if err := pause(ctx, delay); err != nil {
			return err
		}
	}
}

func recoverableSession(err error) bool {
	if errors.Is(err, errReconnect) || errors.Is(err, io.EOF) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Canceled:
		return true
	default:
		return false
	}
}

func (w worker) awaitRetirement(ctx context.Context, unresolved recovery) error {
	ctx, cancel := context.WithTimeout(ctx, 65*time.Second)
	defer cancel()
	for delay := 100 * time.Millisecond; ; delay = min(delay*2, 2*time.Second) {
		retired, retry, err := w.checkRetirement(ctx, unresolved)
		if retired {
			return nil
		}
		if err != nil && !retry {
			return err
		}
		if err := pause(ctx, delay); err != nil {
			return fmt.Errorf("%w: grant %d remained unconfirmed: %v", errReconnect, unresolved.Grant.Sequence, err)
		}
	}
}

func (w worker) checkRetirement(ctx context.Context, unresolved recovery) (retired, retry bool, err error) {
	response, err := w.postResponse(ctx, "/api/hub/workers/multiplexed-push/retired", unresolved)
	if err != nil {
		return false, true, err
	}
	defer response.Body.Close()

	switch response.StatusCode {
	case http.StatusOK:
		raw, err := io.ReadAll(io.LimitReader(response.Body, 1025))
		if err != nil {
			return false, true, err
		}
		var retired *bool
		if len(raw) > 1024 {
			return false, false, fmt.Errorf("oversized grant retirement acknowledgement")
		}
		if err := json.Unmarshal(raw, &retired); err != nil {
			return false, false, fmt.Errorf("invalid grant retirement acknowledgement: %w", err)
		}
		if retired == nil {
			return false, false, fmt.Errorf("empty grant retirement acknowledgement")
		}
		return *retired, !*retired, nil
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false, true, nil
	default:
		if response.StatusCode >= 500 {
			return false, true, nil
		}
		return false, false, fmt.Errorf("grant retirement rejected: %d", response.StatusCode)
	}
}

func pause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// The Hub grants a 45-second renewal. Measure the local deadline from before
// the acknowledged request so transport latency cannot extend local execution.
const heartbeatWindow = 45 * time.Second

func (w worker) renewBeforeWork(ctx context.Context, task task, owner string,
	execution executionLane, typed bool) (time.Time, error) {
	ctx, cancel := context.WithDeadline(ctx, task.LeaseUntil)
	defer cancel()

	if typed {
		start := time.Now()
		code, err := renewTypedLease(execution, task, owner)
		if err != nil {
			return time.Time{}, err
		}
		if code == http.StatusOK {
			return start.Add(heartbeatWindow), nil
		}
		if !transientHTTP(code) {
			return time.Time{}, heartbeatFailure(code)
		}
	}

	path := "/api/hub/tasks/" + task.ID + "/heartbeat"
	lease := map[string]any{"workerId": owner, "epoch": task.Epoch}
	for ctx.Err() == nil {
		start := time.Now()
		code, err := w.post(ctx, path, lease)
		if err == nil {
			if code == http.StatusNoContent {
				return start.Add(heartbeatWindow), nil
			}
			if !transientHTTP(code) {
				return time.Time{}, heartbeatFailure(code)
			}
		}
		if err := pause(ctx, 150*time.Millisecond); err != nil {
			break
		}
	}
	return time.Time{}, fmt.Errorf("%w: heartbeat retry reached the lease deadline", errReconnect)
}

func transientHTTP(code int) bool {
	return code >= 500 || code == http.StatusRequestTimeout || code == http.StatusTooManyRequests
}

func (w worker) register(ctx context.Context, path string, payload any) error {
	code, err := w.post(ctx, path, payload)
	if err != nil || transientHTTP(code) {
		return fmt.Errorf("%w: registration returned %d: %v", errReconnect, code, err)
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("registration rejected: %d", code)
	}
	return nil
}

func heartbeatFailure(code int) error {
	if code == http.StatusConflict {
		return fmt.Errorf("%w: heartbeat lease is stale", errReconnect)
	}
	return fmt.Errorf("heartbeat rejected: %d", code)
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var testUnresolved = recovery{
	Session: identity{SessionID: "session", InstanceID: "instance", OwnerID: "owner"},
	Grant:   grant{Sequence: 17, HubID: "test", Partition: 2, OwnerEpoch: 4, Kind: 1, Credits: 1},
}

func TestRetirementRequiresProofForTheExactGrant(t *testing.T) {
	var checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		var actual recovery
		if request.Method != http.MethodPost || request.URL.Path != "/api/hub/workers/multiplexed-push/retired" ||
			json.NewDecoder(request.Body).Decode(&actual) != nil || actual != testUnresolved {
			t.Errorf("retirement request did not preserve grant identity: %+v", actual)
			response.WriteHeader(http.StatusBadRequest)
			return
		}
		switch checks.Add(1) {
		case 1:
			response.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			fmt.Fprintln(response, "false")
		default:
			fmt.Fprintln(response, "true")
		}
	}))
	defer server.Close()
	worker := worker{base: server.URL, http: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := worker.awaitRetirement(ctx, testUnresolved); err != nil {
		t.Fatal(err)
	}
	if checks.Load() != 3 {
		t.Fatalf("accepted retirement without proof after %d checks", checks.Load())
	}
}

func TestMalformedOrDeniedRetirementCannotReleaseCredit(t *testing.T) {
	for _, test := range []struct {
		code int
		body string
	}{
		{http.StatusOK, "null"},
		{http.StatusOK, "true false"},
		{http.StatusUnauthorized, "true"},
	} {
		t.Run(fmt.Sprintf("%d_%s", test.code, test.body), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				response.WriteHeader(test.code)
				fmt.Fprintln(response, test.body)
			}))
			defer server.Close()
			worker := worker{base: server.URL, http: server.Client()}
			if retired, retry, err := worker.checkRetirement(context.Background(), testUnresolved); retired || retry || err == nil {
				t.Fatalf("invalid retirement was accepted: retired=%t retry=%t err=%v", retired, retry, err)
			}
		})
	}
}

func TestSupervisorPreservesUnresolvedGrantAcrossStreamFailure(t *testing.T) {
	calls := 0
	terminal := status.Error(codes.Unauthenticated, "invalid token")
	err := supervise(context.Background(), func(_ context.Context, progress *recoveryState) error {
		calls++
		switch calls {
		case 1:
			progress.pending = &testUnresolved
			return status.Error(codes.Unavailable, "execution stream closed")
		case 2:
			if progress.pending == nil || *progress.pending != testUnresolved {
				t.Fatal("worker discarded its pending grant")
			}
			return terminal
		default:
			t.Fatal("supervisor retried a definitive rejection")
			return nil
		}
	})
	if !errors.Is(err, terminal) || calls != 2 {
		t.Fatalf("unexpected supervisor result: %d calls, %v", calls, err)
	}
}

func TestHeartbeatRetriesTransientFailureWithSameFence(t *testing.T) {
	var checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		var lease struct {
			WorkerID string `json:"workerId"`
			Epoch    int64  `json:"epoch"`
		}
		if request.URL.Path != "/api/hub/tasks/task-id/heartbeat" ||
			json.NewDecoder(request.Body).Decode(&lease) != nil || lease.WorkerID != "lease-owner" || lease.Epoch != 7 {
			t.Errorf("renewal changed the task fence: %s %+v", request.URL.Path, lease)
			response.WriteHeader(http.StatusBadRequest)
			return
		}
		switch checks.Add(1) {
		case 1:
			response.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			response.WriteHeader(http.StatusNoContent)
		default:
			response.WriteHeader(http.StatusConflict)
		}
	}))
	defer server.Close()
	worker := worker{base: server.URL, http: server.Client()}
	leased := task{ID: "task-id", Epoch: 7, LeaseUntil: time.Now().Add(3 * time.Second)}
	deadline, err := worker.renewBeforeWork(context.Background(), leased, "lease-owner", nil, false)
	if err != nil || !deadline.After(leased.LeaseUntil) || checks.Load() != 2 {
		t.Fatalf("expected acknowledged renewal after retry: until=%s count=%d err=%v", deadline, checks.Load(), err)
	}
	deadline, err = worker.renewBeforeWork(context.Background(), leased, "lease-owner", nil, false)
	if !errors.Is(err, errReconnect) || !deadline.IsZero() || checks.Load() != 3 {
		t.Fatalf("stale heartbeat did not stop the session: until=%s count=%d err=%v", deadline, checks.Load(), err)
	}
}

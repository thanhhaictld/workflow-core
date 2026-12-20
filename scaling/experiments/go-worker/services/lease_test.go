package services

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

func TestLeaseRenewalAndCancellation(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(503)
		case 2:
			w.WriteHeader(204)
		default:
			w.WriteHeader(409)
		}
	}))
	defer server.Close()
	w := Worker{rest: clients.NewREST(server.URL, "", server.Client())}
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	job := model.Task{ID: "test", Epoch: 7, LeaseUntil: time.Now().Add(2 * time.Second)}
	work, finish := w.leaseContext(ctx, job, "owner", 10*time.Millisecond)
	defer finish()
	<-work.Done()
	if calls.Load() != 3 || ctx.Err() != nil {
		t.Fatalf("expected transient retry, renewal and confirmed cancellation, calls=%d", calls.Load())
	}
}

func TestRenewalExtendsDeadlineAndOutageExpires(t *testing.T) {
	for _, renew := range []bool{true, false} {
		t.Run(fmt.Sprint(renew), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if renew {
					w.WriteHeader(204)
				} else {
					w.WriteHeader(503)
				}
			}))
			defer server.Close()
			w := Worker{rest: clients.NewREST(server.URL, "", server.Client())}
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			defer cancel()
			work, finish := w.leaseContext(ctx, model.Task{ID: "test", LeaseUntil: time.Now().Add(1100 * time.Millisecond)}, "owner", 10*time.Millisecond)
			defer finish()
			<-work.Done()
			if (ctx.Err() != nil) != renew {
				t.Fatalf("unexpected expiry after renew=%v", renew)
			}
		})
	}
}

func TestUncertainCompletionReplaysFrozenResult(t *testing.T) {
	for _, alreadyCommitted := range []bool{false, true} {
		t.Run(fmt.Sprint(alreadyCommitted), func(t *testing.T) {
			var frozen []byte
			var committed []byte
			var replays atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received, err := io.ReadAll(r.Body)
				if err != nil || string(received) != string(frozen) {
					t.Errorf("replay changed body: %q != %q", received, frozen)
				}
				if committed != nil && string(committed) != string(received) {
					t.Error("changed duplicate completion")
				}
				replays.Add(1)
				w.WriteHeader(204)
			}))
			defer server.Close()
			executions := 0
			handlers, err := newRegistry("test-hub", 4, []model.Activity{{
				Type: "test-activity", Version: 1,
				Handle: func(context.Context, model.Task) (any, error) {
					executions++
					return map[string]int{"result": 42}, nil
				},
			}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			w := Worker{hubID: "test-hub", rest: clients.NewREST(server.URL, "", server.Client()), registry: handlers}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			job := model.Task{ID: "test", HubID: "test-hub", TaskType: "test-activity", Version: 1, Epoch: 3, LeaseUntil: time.Now().Add(30 * time.Second)}
			err = w.process(ctx, job, clients.Recovery{Session: clients.Identity{SessionID: "test"}, Grant: clients.Grant{Sequence: 1}},
				func(kind, id string, body any) (clients.Reply, error) {
					frozen = body.(json.RawMessage)
					if alreadyCommitted {
						committed = frozen
					}
					return clients.Reply{}, io.EOF
				})
			if err == nil || err.Error() != "complete recovered over REST" || executions != 1 || replays.Load() != 1 {
				t.Fatalf("recovery %v, executions=%d, replays=%d", err, executions, replays.Load())
			}
		})
	}
}

func TestRetirementRequiresPositiveProof(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got clients.Recovery
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || got.Owner() != "push:session:12" {
			t.Errorf("wrong retirement identity: %+v (%v)", got, err)
		}
		if calls.Add(1) == 1 {
			fmt.Fprint(w, "false")
			return
		}
		fmt.Fprint(w, "true")
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	w := Worker{rest: clients.NewREST(server.URL, "", server.Client()), log: log.Default()}
	w.awaitRetirement(ctx, clients.Recovery{Session: clients.Identity{SessionID: "session"}, Grant: clients.Grant{Sequence: 12}})
	if calls.Load() != 2 || ctx.Err() != nil {
		t.Fatalf("retirement calls=%d err=%v", calls.Load(), ctx.Err())
	}
}

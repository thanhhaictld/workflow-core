package services_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients/wire"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/services"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestWorkerRunsRegisteredActivity(t *testing.T) {
	identity := clients.Identity{SessionID: "00000000-0000-0000-0000-000000000001", InstanceID: "test", OwnerID: "owner"}
	hub := &testWorkerTransport{identity: identity, completed: make(chan error, 1)}
	grpcServer := grpc.NewServer()
	wire.RegisterWorkerTransportServer(grpcServer, hub)
	defer grpcServer.Stop()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			grpcServer.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/hub/activity-registrations" || r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unexpected HTTPS registration", http.StatusBadRequest)
			return
		}
		var registration struct {
			HubID        string
			ActivityType string
			Version      int
			Partitions   int
		}
		if err := json.NewDecoder(r.Body).Decode(&registration); err != nil || registration.HubID != "custom-hub" ||
			registration.ActivityType != "echo" || registration.Version != 3 || registration.Partitions != 2 {
			http.Error(w, "invalid HTTPS registration", http.StatusBadRequest)
			t.Errorf("invalid HTTPS registration %+v: %v", registration, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	tlsConfig := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConfig.MinVersion = tls.VersionTLS12
	worker, err := services.NewWorker(services.Config{
		Address: server.Listener.Addr().String(), Token: "test-token", TLSConfig: tlsConfig,
		HubID: "custom-hub", PartitionCount: 2,
	}, []model.Activity{{
		Type: "echo", Version: 3,
		Handle: func(_ context.Context, task model.Task) (any, error) { return task.Payload, nil },
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	select {
	case err := <-hub.completed:
		if err != nil {
			t.Error(err)
		}
	case err := <-done:
		t.Fatalf("worker exited before completing activity: %v", err)
	case <-ctx.Done():
		t.Fatal("worker did not complete the activity")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker exit: %v", err)
	}
}

type testWorkerTransport struct {
	wire.UnimplementedWorkerTransportServer
	identity  clients.Identity
	completed chan error
}

func (h *testWorkerTransport) Control(stream wire.WorkerTransport_ControlServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	var registration clients.Registration
	if first.Kind != "register-distributed" || json.Unmarshal(first.Payload, &registration) != nil ||
		registration.PartitionCount != 2 || registration.ActivitySlots != 1 || registration.WorkflowSlots != 0 ||
		len(registration.Capabilities) != 1 || len(registration.Capabilities[0].Tasks) != 1 ||
		registration.Capabilities[0].Tasks[0] != (clients.TaskCapability{HubID: "custom-hub", TaskType: "echo", Version: 3}) {
		return status.Error(codes.InvalidArgument, "invalid control registration")
	}
	md, _ := metadata.FromIncomingContext(stream.Context())
	if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer test-token" {
		return status.Error(codes.Unauthenticated, "missing token")
	}
	if err := sendTestFrame(stream.Send, "ready", h.identity); err != nil {
		return err
	}
	leaseUntil := time.Now().Add(time.Minute)
	if err := sendTestFrame(stream.Send, "topology", []clients.Route{{
		HubID: "custom-hub", Partition: 1, OwnerEpoch: 9, Session: h.identity, LeaseUntil: leaseUntil,
	}}); err != nil {
		return err
	}
	offer, err := stream.Recv()
	if err != nil {
		return err
	}
	grant := clients.Grant{Sequence: 1, HubID: "custom-hub", Partition: 1, OwnerEpoch: 9, Kind: clients.ActivityTask, Credits: 1}
	var offered []clients.Recovery
	if offer.Kind != "distributed-grants" || json.Unmarshal(offer.Payload, &offered) != nil ||
		len(offered) != 1 || offered[0].Session != h.identity || offered[0].Grant != grant {
		return status.Error(codes.InvalidArgument, "invalid grant")
	}
	if err := sendTestFrame(stream.Send, "assignment", clients.Assignment{
		SessionID: h.identity.SessionID, Grant: grant,
		Tasks: []model.Task{{
			ID: "task", HubID: "custom-hub", PartitionID: 1, TaskType: "echo", Version: 3,
			Epoch: 7, LeaseUntil: leaseUntil, Payload: json.RawMessage(`{"number":9007199254740993}`),
		}},
	}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (h *testWorkerTransport) Execution(stream wire.WorkerTransport_ExecutionServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	var identity clients.Identity
	if first.Kind != "attach" || json.Unmarshal(first.Payload, &identity) != nil || identity != h.identity {
		return status.Error(codes.InvalidArgument, "invalid execution attachment")
	}
	if err := sendTestFrame(stream.Send, "ready", h.identity); err != nil {
		return err
	}
	frame, err := stream.Recv()
	if err != nil {
		return err
	}
	var completion struct {
		WorkerID string
		Epoch    int64
		Result   json.RawMessage
	}
	if frame.Kind != "complete" || frame.ResourceId != "task" || frame.Correlation == "" ||
		json.Unmarshal(frame.Payload, &completion) != nil || completion.WorkerID != "push:00000000000000000000000000000001:1" ||
		completion.Epoch != 7 || string(completion.Result) != `{"number":9007199254740993}` {
		err := status.Error(codes.InvalidArgument, "invalid completion")
		h.completed <- err
		return err
	}
	err = stream.Send(&wire.Frame{Kind: "reply", Correlation: frame.Correlation, Status: http.StatusNoContent})
	h.completed <- err
	<-stream.Context().Done()
	return stream.Context().Err()
}

func sendTestFrame(send func(*wire.Frame) error, kind string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return send(&wire.Frame{Kind: kind, Payload: payload})
}

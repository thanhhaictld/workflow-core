// Package services runs Go activity and native workflow handlers against a Hub.
package services

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"maps"
	"net"
	"net/http"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/model"
)

// Config describes the public worker endpoint and one Hub namespace.
type Config struct {
	Address             string // Public mTLS endpoint as host:port, shared by gRPC and HTTPS.
	Token               string
	TLSConfig           *tls.Config
	HubID               string
	WorkflowConcurrency int
	PartitionCount      int // Must match the Hub's matching partition count.
	Topology            *model.ProcessorTopology
	TopologyKey         string
	Logger              *log.Logger // Defaults to log.Default().
}

// Worker publishes its handlers and limits outstanding grants and running tasks per lane.
type Worker struct {
	address     string
	token       string
	topologyKey string
	tlsConfig   *tls.Config
	hubID       string
	log         *log.Logger
	rest        clients.REST
	registry    registry
}

// NewWorker validates the handler registrations and configures the public Hub clients.
func NewWorker(cfg Config, activities []model.Activity, workflows []model.Workflow) (*Worker, error) {
	host, port, err := net.SplitHostPort(cfg.Address)
	if err != nil || host == "" || port == "" {
		return nil, fmt.Errorf("worker address must be host:port")
	}
	if cfg.Token == "" || cfg.TLSConfig == nil {
		return nil, fmt.Errorf("worker token and TLS configuration are required")
	}
	if !validHubName(cfg.HubID) || cfg.PartitionCount < 1 || cfg.PartitionCount > 4096 {
		return nil, fmt.Errorf("a valid Hub ID and a partition count from 1 to 4096 are required")
	}
	r, err := newRegistry(cfg.HubID, cfg.PartitionCount, activities, workflows)
	if err != nil {
		return nil, err
	}
	if cfg.WorkflowConcurrency < 0 || cfg.WorkflowConcurrency > 256 {
		return nil, fmt.Errorf("workflow concurrency must be between 0 and 256")
	}
	if cfg.WorkflowConcurrency > 0 && len(workflows) > 0 {
		r.registration.WorkflowSlots = cfg.WorkflowConcurrency
	}
	if cfg.Topology != nil {
		topology := *cfg.Topology
		topology.Labels = maps.Clone(topology.Labels)
		r.registration.Topology = &topology
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	httpClient := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: cfg.TLSConfig.Clone()},
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Worker{
		address: cfg.Address, token: cfg.Token, topologyKey: cfg.TopologyKey,
		tlsConfig: cfg.TLSConfig.Clone(), hubID: cfg.HubID, log: logger,
		rest: clients.NewREST("https://"+cfg.Address, cfg.Token, httpClient), registry: r,
	}, nil
}

// Run publishes registrations and reconnects both gRPC streams after a connection
// loss. It blocks until ctx is canceled or startup fails. Call Run once per worker.
func (w *Worker) Run(ctx context.Context) error {
	defer w.rest.CloseIdleConnections()
	conn, err := clients.NewGRPC(w.address, w.tlsConfig, w.token, w.topologyKey)
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, registration := range w.registry.publications {
		if err := w.publish(ctx, registration); err != nil {
			return err
		}
	}
	for ctx.Err() == nil {
		pending, err := w.session(ctx, conn)
		if ctx.Err() != nil {
			break
		}
		w.log.Printf("reconnecting Go worker: %v", err)
		for _, grant := range pending {
			w.awaitRetirement(ctx, grant)
		}
		if !pause(ctx, 500*time.Millisecond) {
			break
		}
	}
	return ctx.Err()
}

func (w *Worker) publish(ctx context.Context, registration publication) error {
	for ctx.Err() == nil {
		code, err := w.rest.Post(ctx, registration.path, registration.body)
		if err == nil && code >= 200 && code < 300 {
			return nil
		}
		if !transient(code, err) {
			return fmt.Errorf("register %s: HTTP %d", registration.name, code)
		}
		w.log.Printf("retrying registration %s: %d %v", registration.name, code, err)
		if !pause(ctx, time.Second) {
			break
		}
	}
	return ctx.Err()
}

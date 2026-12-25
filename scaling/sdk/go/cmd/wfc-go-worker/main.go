// Command wfc-go-worker runs the Go interoperability demo against a public Hub.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

const (
	namespace  = "go-experiment"
	partitions = 4
)

func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("missing %s", name)
	}
	return value
}

func workerTLS() (*tls.Config, error) {
	ca, err := os.ReadFile(requiredEnv("WFC_GO_CA"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid CA")
	}
	cert, err := tls.LoadX509KeyPair(requiredEnv("WFC_GO_CERT"), requiredEnv("WFC_GO_KEY"))
	if err != nil {
		return nil, err
	}
	return &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

func processorTopology() (*sdk.ProcessorTopology, error) {
	region := os.Getenv("WFC_PROCESSOR_REGION")
	if region == "" {
		return nil, nil
	}
	topology := &sdk.ProcessorTopology{
		Region: region,
		NodeID: os.Getenv("WFC_PROCESSOR_NODE_ID"),
		Zone:   os.Getenv("WFC_PROCESSOR_ZONE"),
	}
	if labels := os.Getenv("WFC_PROCESSOR_LABELS"); labels != "" {
		if err := json.Unmarshal([]byte(labels), &topology.Labels); err != nil {
			return nil, fmt.Errorf("invalid processor labels: %w", err)
		}
	}
	return topology, nil
}

func run(ctx context.Context) error {
	address := requiredEnv("WFC_GO_ADDRESS")
	token := requiredEnv("WFC_GO_TOKEN")
	tlsConfig, err := workerTLS()
	if err != nil {
		return err
	}
	topology, err := processorTopology()
	if err != nil {
		return err
	}

	standalone := doubleActivity()
	if testType := os.Getenv("WFC_GO_TEST_ACTIVITY_TYPE"); testType != "" {
		standalone.Type = testType
	}
	if value := os.Getenv("WFC_GO_TEST_ACTIVITY_DELAY"); value != "" {
		delay, err := time.ParseDuration(value)
		if err != nil || delay <= 0 {
			return fmt.Errorf("invalid test activity delay")
		}
		standalone.Handle = delayedHandler(delay, standalone.Handle)
	}
	replay := os.Getenv("WFC_GO_REPLAY_COMPLETION") == "true"
	standalone.VerifyCompletionReplay = replay && standalone.Type == mixedActivity
	activities := []sdk.Activity{standalone}
	if os.Getenv("WFC_GO_MIXED_WORKFLOW") == "true" {
		activities = append(activities, mixedBinding(replay))
	}
	var workflows []sdk.Workflow
	if os.Getenv("WFC_GO_PORTABLE_WORKFLOW") == "true" {
		workflows = append(workflows, portableWorkflow())
	}
	worker, err := sdk.New(sdk.Config{
		Address: address, Token: token, TLSConfig: tlsConfig, HubID: namespace, PartitionCount: partitions,
		Topology: topology, TopologyKey: os.Getenv("WFC_PROCESSOR_TOPOLOGY_KEY"),
	})
	if err != nil { return err }
	for _, activity := range activities { if err := worker.RegisterActivity(activity); err != nil { return err } }
	for _, workflow := range workflows { if err := worker.RegisterWorkflow(workflow); err != nil { return err } }
	return worker.Run(ctx)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

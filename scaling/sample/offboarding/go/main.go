package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	address, token := os.Getenv("WFC_GO_ADDRESS"), os.Getenv("WFC_GO_TOKEN")
	caPath, certPath, keyPath := os.Getenv("WFC_GO_CA"), os.Getenv("WFC_GO_CERT"), os.Getenv("WFC_GO_KEY")
	if address == "" || token == "" || caPath == "" || certPath == "" || keyPath == "" {
		return fmt.Errorf("WFC_GO_ADDRESS, WFC_GO_TOKEN and Go client certificate paths are required")
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return fmt.Errorf("read worker CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("worker CA contains no certificates")
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return fmt.Errorf("load worker client identity: %w", err)
	}

	worker, err := sdk.New(sdk.Config{
		Address: address, Token: token, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{cert}},
		HubID: "offboarding", PartitionCount: 4, Logger: log.New(os.Stdout, "go-offboarding ", log.LstdFlags|log.LUTC),
	})
	if err != nil {
		return err
	}
	if err := worker.RegisterWorkflow(offboardingWorkflow()); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err = worker.Run(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

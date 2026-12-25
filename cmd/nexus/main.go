package main

import (
	"context"
	"fmt"
	"log"

	"github.com/DebPaine/nexus/internal/broker"
	"github.com/DebPaine/nexus/internal/enricher"
	"github.com/DebPaine/nexus/internal/ingester"
	"github.com/nats-io/nats.go"
	"golang.org/x/sync/errgroup"
)

// Start Nats, Ingester, Enricher, and Exporter
func main() {
	g, ctx := errgroup.WithContext(context.Background())

	nb, err := broker.NewNatsBroker(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer nb.Close()

	g.Go(func() error {
		return ingester.StartIngester(ctx, nb)
	})

	g.Go(func() error {
		return enricher.StartEnricher(ctx, nb)
	})

	if err = g.Wait(); err != nil {
		log.Fatal(err)
	}

	fmt.Println("Nexus shutting down")
}

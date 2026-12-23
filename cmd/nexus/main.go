package main

import (
	"context"
	"fmt"
	"log"

	"github.com/DebPaine/nexus/internal/broker"
	"github.com/DebPaine/nexus/internal/ingester"
	"github.com/nats-io/nats.go"
	"golang.org/x/sync/errgroup"
)

// Start Nats, Ingester, Enricher, and Exporter
func main() {
	g, ctx := errgroup.WithContext(context.Background())

	natsBroker, err := broker.NewNatsBroker(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer natsBroker.Close()

	g.Go(func() error {
		return ingester.StartIngester(ctx, natsBroker)
	})

	//g.Go(func() error {
	//	return enricher.StartEnricher(ctx)
	//})

	if err := g.Wait(); err != nil {
		log.Fatal(err)
	}

	fmt.Println("Nexus started")
}

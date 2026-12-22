package main

import (
	"context"
	"fmt"
	"time"

	"github.com/DebPaine/nats-lab/internal/broker"
	"github.com/DebPaine/nats-lab/internal/ingester"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go broker.StartNats(ctx)
	time.Sleep(1 * time.Second)
	go ingester.StartIngester()
	time.Sleep(1 * time.Second)
	fmt.Println("started")
}

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/DebPaine/nexus/internal/broker"
	"github.com/DebPaine/nexus/internal/ingester"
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

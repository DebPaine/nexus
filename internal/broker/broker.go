package broker

import (
	"context"
	"log"

	"github.com/nats-io/nats.go"
)

func StartNats(ctx context.Context) {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Printf("Couldn't connect to Nats server, error: %v", err)
		return
	}
	defer nc.Drain()
	log.Println("Connected to NATS")

	<-ctx.Done()
}

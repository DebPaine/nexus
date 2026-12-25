package enricher

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"

	"github.com/DebPaine/nexus/internal/broker"
	"github.com/DebPaine/nexus/internal/event"
	"github.com/DebPaine/nexus/internal/ingester"
	"github.com/nats-io/nats.go"
)

const EnrichedEventSubject = "events.enriched"

func StartEnricher(ctx context.Context, nb *broker.NatsBroker) error {
	sub, err := nb.Conn.Subscribe(ingester.RawEventSubject, func(msg *nats.Msg) {
		if err := handleEvent(nb, msg.Data); err != nil {
			log.Printf("failed to handle event: %v", err)
		}
	})
	if err != nil {
		return fmt.Errorf("enricher failed to subscribe: %v", err)
	}

	<-ctx.Done()
	return sub.Drain()
}

func handleEvent(nb *broker.NatsBroker, data []byte) error {
	var rawEvent event.RawEvent
	if err := json.Unmarshal(data, &rawEvent); err != nil {
		return fmt.Errorf("enricher failed to unmarshal raw event: %w", err)
	}

	enrichedEvent := event.EnrichedEvent{
		RawEvent: rawEvent,
		Metadata: fmt.Sprintf("random metadata no: %d", rand.Intn(10)),
	}

	payload, err := json.Marshal(enrichedEvent)
	if err != nil {
		return fmt.Errorf("enricher failed to marshal enriched event: %w", err)
	}

	return nb.SinkEvent(EnrichedEventSubject, payload)
}

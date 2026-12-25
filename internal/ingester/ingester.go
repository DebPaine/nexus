package ingester

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/DebPaine/nexus/internal/broker"
	"github.com/DebPaine/nexus/internal/event"
)

const RawEventSubject = "events.raw"

func StartIngester(ctx context.Context, nb *broker.NatsBroker) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/events", makeEventHandler(nb))

	srv := http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	errChan := make(chan error, 1)
	go func() {
		log.Println("Starting Ingester")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errChan <- err
		}
	}()

	select {
	case err := <-errChan:
		return fmt.Errorf("ingester exited with error: %w", err)
	case <-ctx.Done():
		log.Println("Shutting down Ingester...")
		// Wait for max 5 seconds to drain the server connections then shutdown
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		return srv.Shutdown(shutdownCtx)
	}
}

// Ingest events then publish them to NATS subject
func makeEventHandler(nb *broker.NatsBroker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var rawEvent event.RawEvent
		if err := json.NewDecoder(r.Body).Decode(&rawEvent); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if !rawEvent.Valid() {
			http.Error(w, "Invalid event", http.StatusBadRequest)
			return
		}

		validRawEvent, err := json.Marshal(rawEvent)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if err = nb.SinkEvent(RawEventSubject, validRawEvent); err != nil {
			log.Printf("Error on sink event: %v", err)
			return
		}

		if _, err = w.Write([]byte("Event published to NATS")); err != nil {
			log.Println(err)
			return
		}
	}
}

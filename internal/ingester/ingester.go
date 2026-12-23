package ingester

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/DebPaine/nexus/internal/broker"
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
		log.Println("Error starting Ingester:", err)
		return err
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

		rawEvent, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if !json.Valid(rawEvent) {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}

		err = nb.SinkEvent(RawEventSubject, rawEvent)
		if err != nil {
			log.Printf("Error on sink event: %v", err)
			return
		}

		_, err = w.Write([]byte("Event published to NATS"))
		if err != nil {
			log.Println(err)
			return
		}
	}
}

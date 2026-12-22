package ingester

import (
	"fmt"
	"log"
	"net/http"
)

type RawEvent struct {
	Id        string `json:"id"`
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
}

func StartIngester() {
	mux := http.NewServeMux()
	mux.HandleFunc("/events", handleEvents)

	fmt.Println("starting ingester")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
}

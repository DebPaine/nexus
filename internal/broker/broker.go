package broker

import (
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
)

type NatsBroker struct {
	Conn *nats.Conn
}

func NewNatsBroker(url string) (*NatsBroker, error) {
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("could not connect to NATS: %v", err)
	}

	log.Println("Connected to NATS server")
	return &NatsBroker{Conn: nc}, nil
}

func (nb *NatsBroker) Close() {
	if nb.Conn != nil {
		if err := nb.Conn.Drain(); err != nil {
			log.Printf("Couldn't drain connection, error: %v", err)
		}
	}
}

func (nb *NatsBroker) SinkEvent(subject string, e []byte) error {
	if !nb.Conn.IsConnected() {
		return fmt.Errorf("NATS broker is not connected")
	}

	return nb.Conn.Publish(subject, e)
}

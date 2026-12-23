package broker

import (
	"errors"
	"log"

	"github.com/nats-io/nats.go"
)

type NatsBroker struct {
	Conn *nats.Conn
}

func NewNatsBroker(url string) (*NatsBroker, error) {
	nc, err := nats.Connect(url)
	if err != nil {
		log.Printf("Couldn't connect to NATS server, error: %v", err)
		return nil, err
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
		return errors.New("NATS server is currently disconnected")
	}

	err := nb.Conn.Publish(subject, e)
	if err != nil {
		log.Printf("Couldn't publish event, error: %v", err)
		return err
	}

	return nil
}

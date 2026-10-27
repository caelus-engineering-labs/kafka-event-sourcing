package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// The event store is one Kafka topic. Every event about an account is keyed
// by its ID, and the topic keeps everything forever: it is not a queue that
// forgets, it is the database.
const topic = "account-events"

// Event is a fact that happened to an account. Events are never changed or
// deleted; the current state is whatever you get by applying them in order.
type Event struct {
	Account string    `json:"account"`
	Version int64     `json:"version"` // 1 for the account's first event, then 2, 3, ...
	Type    string    `json:"type"`    // "Deposited" or "Withdrawn"
	Amount  int64     `json:"amount"`
	At      time.Time `json:"at"`
}

// Account is the state of one account, derived from its events.
type Account struct {
	Balance int64 `json:"balance"`
	Version int64 `json:"version"`
}

// Apply folds one event into the account. An event that is not the next
// version has been applied already, so it is skipped: replaying is safe.
func (a *Account) Apply(e Event) bool {
	if e.Version != a.Version+1 {
		return false
	}
	switch e.Type {
	case "Deposited":
		a.Balance += e.Amount
	case "Withdrawn":
		a.Balance -= e.Amount
	}
	a.Version = e.Version
	return true
}

// ensureTopic creates the event store topic if it does not exist yet, with
// retention switched off so no event is ever deleted. It waits for Kafka.
func ensureTopic(broker string) {
	for {
		err := createTopic(broker)
		if err == nil || errors.Is(err, kafka.TopicAlreadyExists) {
			return
		}
		log.Printf("waiting for Kafka at %s: %v", broker, err)
		time.Sleep(2 * time.Second)
	}
}

func createTopic(broker string) error {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1, // one partition: one total order of all events
		ReplicationFactor: 1, // one broker in this demo
		ConfigEntries: []kafka.ConfigEntry{
			{ConfigName: "retention.ms", ConfigValue: "-1"},    // keep events forever...
			{ConfigName: "retention.bytes", ConfigValue: "-1"}, // ...however many there are
		},
	})
}

// replay reads the event store from the very first event and calls fn for
// each one, in order. It calls caughtUp once it has read every event that
// existed when it started, then keeps following new ones until ctx ends.
func replay(ctx context.Context, broker string, fn func(Event), caughtUp func(n int64)) error {
	conn, err := kafka.DialLeader(ctx, "tcp", broker, topic, 0)
	if err != nil {
		return err
	}
	end, err := conn.ReadLastOffset() // how far "the past" goes
	conn.Close()
	if err != nil {
		return err
	}

	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, Partition: 0, MaxWait: 100 * time.Millisecond})
	defer r.Close()
	if err := r.SetOffset(kafka.FirstOffset); err != nil {
		return err
	}
	if end == 0 {
		caughtUp(0)
	}
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return err
		}
		var e Event
		if err := json.Unmarshal(m.Value, &e); err != nil {
			log.Printf("skipping unreadable event at offset %d: %v", m.Offset, err)
			continue
		}
		fn(e)
		if m.Offset+1 == end {
			caughtUp(end)
		}
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// The event store is one Kafka topic that keeps every event forever. Each
// event is keyed by employee, so an employee's events stay in order.
const topic = "salary-events"

// Event is something that happened to an employee. Events are only ever
// added, never changed: salaries, totals and histories are all worked out
// from them.
type Event struct {
	Type     string `json:"type"`     // "Hired", "Raised" or "SalaryPaid"
	Employee string `json:"employee"` // "E001" ... "E100"
	Month    string `json:"month"`    // "2015-01": the month it happened in
	Name     string `json:"name,omitempty"`
	Dept     string `json:"dept,omitempty"`
	Salary   int64  `json:"salary,omitempty"` // Hired, Raised: the new monthly salary
	Reason   string `json:"reason,omitempty"` // Raised: "annual review" or "promotion"
	Amount   int64  `json:"amount,omitempty"` // SalaryPaid: what was paid that month
}

// ensureTopic creates the topic with retention switched off, waiting for
// Kafka if it is not up yet.
func ensureTopic(broker string) error {
	for start := time.Now(); ; time.Sleep(time.Second) {
		conn, err := kafka.Dial("tcp", broker)
		if err == nil {
			err = conn.CreateTopics(kafka.TopicConfig{
				Topic:             topic,
				NumPartitions:     1, // one partition: one order for everything, easy to replay
				ReplicationFactor: 1,
				ConfigEntries: []kafka.ConfigEntry{
					{ConfigName: "retention.ms", ConfigValue: "-1"}, // an event store forgets nothing
					{ConfigName: "retention.bytes", ConfigValue: "-1"},
				},
			})
			conn.Close()
		}
		if err == nil || errors.Is(err, kafka.TopicAlreadyExists) {
			return nil
		}
		if time.Since(start) > time.Minute {
			return err
		}
	}
}

// readAll replays the event store from the first event to the last one
// that exists right now.
func readAll(broker string) ([]Event, error) {
	ctx := context.Background()
	conn, err := kafka.DialLeader(ctx, "tcp", broker, topic, 0)
	if err != nil {
		return nil, err
	}
	end, err := conn.ReadLastOffset()
	conn.Close()
	if err != nil || end == 0 {
		return nil, err
	}

	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, Partition: 0, MaxBytes: 10 << 20,
		MaxWait: 100 * time.Millisecond}) // the default, 10s, can leave a fetch waiting for more data
	defer r.Close()
	events := make([]Event, 0, end)
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return nil, err
		}
		var e Event
		if err := json.Unmarshal(m.Value, &e); err != nil {
			log.Printf("skipping unreadable event at offset %d: %v", m.Offset, err)
		} else {
			events = append(events, e)
		}
		if m.Offset+1 >= end {
			return events, nil
		}
	}
}

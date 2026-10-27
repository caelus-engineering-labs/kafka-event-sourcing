// Command event-sourcing is a minimal event-sourced bank on Kafka.
//
//	event-sourcing bank        the write side: commands in, events out
//	event-sourcing statement   a read model rebuilt from the same events
package main

import (
	"fmt"
	"os"
)

func main() {
	broker := os.Getenv("BROKER")
	if broker == "" {
		broker = "kafka:9092"
	}
	role := ""
	if len(os.Args) == 2 {
		role = os.Args[1]
	}
	switch role {
	case "bank":
		runBank(broker)
	case "statement":
		runStatement(broker)
	default:
		fmt.Fprintln(os.Stderr, "usage: event-sourcing bank|statement")
		os.Exit(2)
	}
}

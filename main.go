// Command event-sourcing is a minimal event-sourced bank on Kafka.
//
//	event-sourcing bank        the write side: commands in, events out
//	event-sourcing statement   a read model rebuilt from the same events
//	event-sourcing demo        plays a scenario against both and narrates it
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
	case "demo":
		runDemo("http://bank", "http://statement")
	default:
		fmt.Fprintln(os.Stderr, "usage: event-sourcing bank|statement|demo")
		os.Exit(2)
	}
}

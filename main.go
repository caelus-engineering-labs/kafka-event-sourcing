// Command salaries writes 10 years of payroll events for 100 employees to
// Kafka, and reports on them by replaying the events.
//
//	salaries produce [-pace 20ms]   write the events, month by month
//	salaries report [-year 2024]    replay them and print tables
//	salaries csv                    replay them and write every monthly salary as CSV
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	broker := os.Getenv("BROKER")
	if broker == "" {
		broker = "localhost:9094" // Kafka from docker compose, seen from this machine
	}
	if len(os.Args) < 2 {
		usage()
	}
	flags := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	pace := flags.Duration("pace", 0, "produce: pause after each month, to watch it happen")
	year := flags.String("year", "", "report: the year to show every monthly salary for (default: the last)")
	flags.Parse(os.Args[2:])

	var err error
	switch os.Args[1] {
	case "produce":
		err = produce(broker, *pace)
	case "report":
		err = report(broker, *year)
	case "csv":
		err = exportCSV(broker, os.Stdout)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: salaries produce [-pace 20ms] | salaries report [-year 2024] | salaries csv")
	os.Exit(2)
}

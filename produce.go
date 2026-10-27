package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/segmentio/kafka-go"
)

// produce plays out 10 years of payroll for 100 employees, month by month,
// and appends every event to Kafka as it happens:
//
//   - January 2015: all 100 are hired, each with a starting salary
//   - every April: an annual review, a raise of 3% to 12%
//   - now and then in October: a promotion, a raise of 15% to 25%
//   - every month: each employee is paid their current salary
//
// The random numbers are seeded, so every run tells the same story.
func produce(broker string, pace time.Duration) error {
	if err := ensureTopic(broker); err != nil {
		return err
	}
	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchTimeout: time.Millisecond}
	defer w.Close()

	rng := rand.New(rand.NewPCG(2015, 2024))
	staff := hire(rng)
	total := 0
	fmt.Printf("  %-4s  %13s  %7s  %10s  %12s\n", "year", "salaries paid", "raises", "promotions", "events total")

	for year := 2015; year <= 2024; year++ {
		var paid, raises, promotions int
		for month := 1; month <= 12; month++ {
			m := fmt.Sprintf("%d-%02d", year, month)
			var events []Event
			for _, s := range staff {
				switch {
				case year == 2015 && month == 1:
					events = append(events, Event{Type: "Hired", Employee: s.id, Month: m, Name: s.name, Dept: s.dept, Salary: s.salary})
				case month == 4:
					s.salary = round(s.salary * (103 + rng.Int64N(10)) / 100)
					events = append(events, Event{Type: "Raised", Employee: s.id, Month: m, Salary: s.salary, Reason: "annual review"})
					raises++
				case month == 10 && rng.IntN(100) < 6:
					s.salary = round(s.salary * (115 + rng.Int64N(11)) / 100)
					events = append(events, Event{Type: "Raised", Employee: s.id, Month: m, Salary: s.salary, Reason: "promotion"})
					promotions++
				}
				events = append(events, Event{Type: "SalaryPaid", Employee: s.id, Month: m, Amount: s.salary})
				paid++
			}
			if err := write(w, events); err != nil {
				return err
			}
			total += len(events)
			time.Sleep(pace)
		}
		fmt.Printf("  %-4d  %13s  %7d  %10d  %12s\n", year, thousands(int64(paid)), raises, promotions, thousands(int64(total)))
	}
	return nil
}

func write(w *kafka.Writer, events []Event) error {
	msgs := make([]kafka.Message, len(events))
	for i, e := range events {
		value, _ := json.Marshal(e)
		msgs[i] = kafka.Message{Key: []byte(e.Employee), Value: value}
	}
	return w.WriteMessages(context.Background(), msgs...)
}

type employee struct {
	id, name, dept string
	salary         int64
}

// hire makes up 100 employees across five departments, with starting
// salaries (monthly, INR) in their department's range.
func hire(rng *rand.Rand) []*employee {
	first := []string{"Aarav", "Diya", "Kabir", "Meera", "Rohan", "Ananya", "Vikram", "Isha", "Arjun", "Priya",
		"Nikhil", "Sara", "Rahul", "Kavya", "Aditya", "Neha", "Karan", "Pooja", "Siddharth", "Tara"}
	last := []string{"Sharma", "Iyer", "Khan", "Reddy", "Patel", "Nair", "Gupta", "Das", "Menon", "Joshi"}
	depts := []struct {
		name     string
		low, top int64
	}{
		{"Engineering", 70_000, 140_000}, {"Sales", 45_000, 95_000}, {"Finance", 60_000, 120_000},
		{"HR", 40_000, 80_000}, {"Operations", 35_000, 75_000},
	}
	staff := make([]*employee, 100)
	for i := range staff {
		d := depts[i%len(depts)]
		staff[i] = &employee{
			id:     fmt.Sprintf("E%03d", i+1),
			name:   first[i%len(first)] + " " + last[(i/len(first)+i)%len(last)],
			dept:   d.name,
			salary: round(d.low + rng.Int64N(d.top-d.low)),
		}
	}
	return staff
}

// round rounds a salary to the nearest 100.
func round(n int64) int64 { return (n + 50) / 100 * 100 }

package main

import (
	"cmp"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
)

// person is one employee as the events describe them, up to some month.
type person struct {
	id, name, dept string
	start, salary  int64   // starting and current monthly salary
	paid           int64   // everything paid so far
	history        []Event // Hired and Raised, in order
}

// fold replays events, in order, up to and including the month until
// ("" for all of them), and returns every employee as they were then.
// This is the whole of event sourcing: state is never stored, only derived.
func fold(events []Event, until string) map[string]*person {
	people := map[string]*person{}
	for _, e := range events {
		if until != "" && e.Month > until {
			break // events are in month order, so nothing later is needed
		}
		p := people[e.Employee]
		switch e.Type {
		case "Hired":
			p = &person{id: e.Employee, name: e.Name, dept: e.Dept, start: e.Salary, salary: e.Salary}
			people[e.Employee] = p
			p.history = append(p.history, e)
		case "Raised":
			p.salary = e.Salary
			p.history = append(p.history, e)
		case "SalaryPaid":
			p.paid += e.Amount
		}
	}
	return people
}

// report replays every event and prints the tables, ending with every
// employee's salary for each month of year ("" for the last year).
func report(broker, year string) error {
	start := time.Now()
	events, err := replayAll(broker)
	if err != nil {
		return err
	}
	fmt.Printf("Replayed %s events from Kafka in %v. Everything below is worked out from them alone.\n",
		thousands(int64(len(events))), time.Since(start).Round(time.Millisecond))
	people := fold(events, "")

	// Events by type.
	byType := map[string]int64{}
	for _, e := range events {
		byType[e.Type]++
	}
	t := newTable("event type", "count")
	for _, k := range slices.Sorted(maps.Keys(byType)) {
		t.row(k, thousands(byType[k]))
	}
	t.print("EVENTS IN THE STORE")

	// Payroll by year.
	type yearly struct {
		paid, payments, raises, promotions int64
		staff                              map[string]bool
	}
	years := map[string]*yearly{}
	for _, e := range events {
		y := years[e.Month[:4]]
		if y == nil {
			y = &yearly{staff: map[string]bool{}}
			years[e.Month[:4]] = y
		}
		switch {
		case e.Type == "SalaryPaid":
			y.paid += e.Amount
			y.payments++
			y.staff[e.Employee] = true
		case e.Reason == "annual review":
			y.raises++
		case e.Reason == "promotion":
			y.promotions++
		}
	}
	t = newTable("year", "employees", "total paid (INR)", "average monthly salary", "annual raises", "promotions")
	var grand int64
	for _, y := range slices.Sorted(maps.Keys(years)) {
		v := years[y]
		grand += v.paid
		t.row(y, fmt.Sprint(len(v.staff)), thousands(v.paid), thousands(v.paid/v.payments), fmt.Sprint(v.raises), fmt.Sprint(v.promotions))
	}
	t.row("all", "", thousands(grand), "", "", "")
	t.print("PAYROLL BY YEAR")

	// Departments, as of the last month.
	type dept struct{ staff, monthly, top int64 }
	depts := map[string]*dept{}
	for _, p := range people {
		d := depts[p.dept]
		if d == nil {
			d = &dept{}
			depts[p.dept] = d
		}
		d.staff++
		d.monthly += p.salary
		d.top = max(d.top, p.salary)
	}
	last := events[len(events)-1].Month
	t = newTable("department", "employees", "monthly payroll", "average salary", "highest salary")
	for _, name := range slices.Sorted(maps.Keys(depts)) {
		d := depts[name]
		t.row(name, fmt.Sprint(d.staff), thousands(d.monthly), thousands(d.monthly/d.staff), thousands(d.top))
	}
	t.print("DEPARTMENTS, AS OF " + last)

	// Top 10 earners over the whole period.
	all := slices.Collect(maps.Values(people))
	slices.SortFunc(all, func(a, b *person) int { return cmp.Compare(b.paid, a.paid) })
	t = newTable("#", "employee", "name", "department", "starting salary", "salary now", "growth", "total paid")
	for i, p := range all[:10] {
		t.row(fmt.Sprint(i+1), p.id, p.name, p.dept, thousands(p.start), thousands(p.salary),
			fmt.Sprintf("%+.0f%%", float64(p.salary-p.start)*100/float64(p.start)), thousands(p.paid))
	}
	t.print("TOP 10 EARNERS, " + events[0].Month[:4] + " TO " + last[:4])

	// One employee's history: the one whose pay grew most.
	growth := func(p *person) float64 { return float64(p.salary) / float64(p.start) }
	slices.SortFunc(all, func(a, b *person) int { return cmp.Compare(growth(b), growth(a)) })
	p := all[0]
	t = newTable("month", "event", "monthly salary", "change")
	prev := int64(0)
	for _, e := range p.history {
		what, change := e.Type, ""
		if e.Type == "Raised" {
			what = "Raised (" + e.Reason + ")"
			change = fmt.Sprintf("%+.1f%%", float64(e.Salary-prev)*100/float64(prev))
		}
		t.row(e.Month, what, thousands(e.Salary), change)
		prev = e.Salary
	}
	t.print(fmt.Sprintf("SALARY HISTORY OF %s, %s (%s): THE BIGGEST GROWTH", p.id, p.name, p.dept))

	// Time travel: the payroll as it was on past dates.
	t = newTable("as of", "employees", "monthly payroll", "average salary", "highest salary", "paid to date")
	for _, when := range []string{"2015-01", "2017-06", "2020-03", "2022-12", last} {
		var monthly, top, paid int64
		then := fold(events, when)
		for _, p := range then {
			monthly += p.salary
			top = max(top, p.salary)
			paid += p.paid
		}
		t.row(when, fmt.Sprint(len(then)), thousands(monthly), thousands(monthly/int64(len(then))), thousands(top), thousands(paid))
	}
	t.print("TIME TRAVEL: THE PAYROLL AS IT WAS (each row replays only the events up to that month)")

	if year == "" {
		year = last[:4]
	}
	return monthly(events).printYear(year)
}

// exportCSV replays every event and writes every employee's salary for
// every month as CSV.
func exportCSV(broker string, w io.Writer) error {
	events, err := replayAll(broker)
	if err != nil {
		return err
	}
	return monthly(events).writeCSV(w)
}

func replayAll(broker string) ([]Event, error) {
	events, err := readAll(broker)
	if err == nil && len(events) == 0 {
		err = fmt.Errorf("the topic %q is empty: run produce first", topic)
	}
	return events, err
}

// table collects rows under a header and prints them lined up. Columns
// whose values look like numbers are aligned to the right.
type table struct {
	head []string
	rows [][]string
}

func newTable(head ...string) *table { return &table{head: head} }

func (t *table) row(cells ...string) { t.rows = append(t.rows, cells) }

func (t *table) print(title string) {
	width := make([]int, len(t.head))
	numeric := make([]bool, len(t.head))
	for c, h := range t.head {
		width[c], numeric[c] = len(h), true
		for _, r := range t.rows {
			width[c] = max(width[c], len(r[c]))
			if r[c] != "" && !strings.ContainsAny(r[c][:1], "0123456789+-") {
				numeric[c] = false
			}
		}
	}
	line := func(cells []string) {
		out := make([]string, len(cells))
		for c, cell := range cells {
			if numeric[c] {
				out[c] = fmt.Sprintf("%*s", width[c], cell)
			} else {
				out[c] = fmt.Sprintf("%-*s", width[c], cell)
			}
		}
		fmt.Println("  " + strings.TrimRight(strings.Join(out, "  "), " "))
	}
	fmt.Printf("\n%s\n", title)
	line(t.head)
	rule := make([]string, len(width))
	for c, w := range width {
		rule[c] = strings.Repeat("-", w)
	}
	line(rule)
	for _, r := range t.rows {
		line(r)
	}
}

// thousands formats 1234567 as 1,234,567.
func thousands(n int64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0 && s[i-1] != '-'; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

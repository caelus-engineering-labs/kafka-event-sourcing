package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
)

// grid is every employee's salary, month by month, worked out from the
// SalaryPaid events alone: paid[employee][month] is what they were paid.
type grid struct {
	people map[string]*person // for names and departments
	ids    []string           // E001 ... E100
	months []string           // 2015-01 ... 2024-12
	paid   map[string]map[string]int64
}

func monthly(events []Event) grid {
	g := grid{people: fold(events, ""), paid: map[string]map[string]int64{}}
	seen := map[string]bool{}
	for _, e := range events {
		if e.Type != "SalaryPaid" {
			continue
		}
		if g.paid[e.Employee] == nil {
			g.paid[e.Employee] = map[string]int64{}
		}
		g.paid[e.Employee][e.Month] = e.Amount
		seen[e.Month] = true
	}
	g.ids = slices.Sorted(maps.Keys(g.paid))
	g.months = slices.Sorted(maps.Keys(seen))
	return g
}

// printYear prints every employee's salary for each month of one year, and
// marks with * each month a raise took effect.
func (g grid) printYear(year string) error {
	var months []string
	for _, m := range g.months {
		if m[:4] == year {
			months = append(months, m)
		}
	}
	if len(months) == 0 {
		return fmt.Errorf("no salaries were paid in %q: the events cover %s to %s", year, g.months[0], g.months[len(g.months)-1])
	}
	names := []string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	head := []string{"employee", "name"} // departments are in the CSV, and in their own table
	for _, m := range months {
		month, _ := strconv.Atoi(m[5:])
		head = append(head, names[month-1]+" ") // the space lines up with the * after a salary
	}
	t := newTable(head...)
	for _, id := range g.ids {
		p := g.people[id]
		row := []string{id, p.name}
		for _, m := range months {
			amount, mark := g.paid[id][m], " "
			if prev, ok := g.paid[id][previousMonth(m)]; ok && amount != prev {
				mark = "*"
			}
			row = append(row, thousands(amount)+mark)
		}
		t.row(row...)
	}
	t.print(fmt.Sprintf("MONTHLY SALARIES, %s, EVERY EMPLOYEE (* = a raise took effect that month)", year))
	return nil
}

// writeCSV writes the whole grid: a row per employee, a column per month.
func (g grid) writeCSV(w io.Writer) error {
	out := csv.NewWriter(w)
	out.Write(append([]string{"employee", "name", "department"}, g.months...))
	for _, id := range g.ids {
		p := g.people[id]
		row := []string{id, p.name, p.dept}
		for _, m := range g.months {
			row = append(row, strconv.FormatInt(g.paid[id][m], 10))
		}
		out.Write(row)
	}
	out.Flush()
	return out.Error()
}

// previousMonth turns "2016-01" into "2015-12".
func previousMonth(m string) string {
	y, _ := strconv.Atoi(m[:4])
	mo, _ := strconv.Atoi(m[5:])
	if mo == 1 {
		return fmt.Sprintf("%d-12", y-1)
	}
	return fmt.Sprintf("%d-%02d", y, mo-1)
}

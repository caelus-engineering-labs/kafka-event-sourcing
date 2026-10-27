package main

import (
	"strings"
	"testing"
)

var history = []Event{
	{Type: "Hired", Employee: "E001", Month: "2015-01", Name: "Aarav Sharma", Dept: "HR", Salary: 50_000},
	{Type: "SalaryPaid", Employee: "E001", Month: "2015-01", Amount: 50_000},
	{Type: "SalaryPaid", Employee: "E001", Month: "2015-02", Amount: 50_000},
	{Type: "Raised", Employee: "E001", Month: "2015-03", Salary: 55_000, Reason: "annual review"},
	{Type: "SalaryPaid", Employee: "E001", Month: "2015-03", Amount: 55_000},
}

// State is worked out from the events, and can be worked out as of any month.
func TestFold(t *testing.T) {
	now := fold(history, "")["E001"]
	if now.salary != 55_000 || now.paid != 155_000 || now.start != 50_000 || len(now.history) != 2 {
		t.Fatalf("now: %+v", now)
	}
	then := fold(history, "2015-02")["E001"]
	if then.salary != 50_000 || then.paid != 100_000 {
		t.Fatalf("as of 2015-02: %+v, want salary 50,000 and 100,000 paid", then)
	}
}

func TestThousands(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567", -1234: "-1,234"} {
		if got := thousands(n); got != want {
			t.Errorf("thousands(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestMonthlyGrid(t *testing.T) {
	g := monthly(history)
	if len(g.ids) != 1 || len(g.months) != 3 || g.paid["E001"]["2015-03"] != 55_000 {
		t.Fatalf("grid: ids %v, months %v, paid %v", g.ids, g.months, g.paid)
	}
	var out strings.Builder
	g.writeCSV(&out)
	want := "employee,name,department,2015-01,2015-02,2015-03\nE001,Aarav Sharma,HR,50000,50000,55000\n"
	if out.String() != want {
		t.Fatalf("csv:\n%s\nwant:\n%s", out.String(), want)
	}
	if previousMonth("2016-01") != "2015-12" || previousMonth("2016-07") != "2016-06" {
		t.Fatal("previousMonth")
	}
}

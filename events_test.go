package main

import "testing"

// State is a fold over the events. Replaying them, even twice, gives the same answer.
func TestApplyFoldsEventsAndSkipsReplays(t *testing.T) {
	events := []Event{
		{Account: "alice", Version: 1, Type: "Deposited", Amount: 100},
		{Account: "alice", Version: 2, Type: "Withdrawn", Amount: 30},
		{Account: "alice", Version: 3, Type: "Deposited", Amount: 5},
	}
	var a Account
	for range 2 { // the second pass is a replay of events already applied
		for _, e := range events {
			a.Apply(e)
		}
	}
	if a.Balance != 75 || a.Version != 3 {
		t.Fatalf("got %+v, want balance 75 at version 3", a)
	}
	if a.Apply(Event{Version: 5, Type: "Deposited", Amount: 1}) {
		t.Fatal("applied an event with a gap before it")
	}
}

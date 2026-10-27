package main

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"
)

// statement is a read model: a projection of the same events into a
// different shape, here every account's statement line by line. It keeps
// nothing of its own. On every start it rebuilds itself from the first event,
// then follows new ones as the bank appends them.
type statement struct {
	mu    sync.Mutex
	lines map[string][]Line
	state map[string]*Account
}

// Line is one line of a statement.
type Line struct {
	Version int64     `json:"version"`
	At      time.Time `json:"at"`
	Type    string    `json:"type"`
	Amount  int64     `json:"amount"`
	Balance int64     `json:"balance"`
}

func runStatement(broker string) {
	s := &statement{lines: map[string][]Line{}, state: map[string]*Account{}}
	go func() {
		ensureTopic(broker)
		start := time.Now()
		err := replay(context.Background(), broker, s.apply, func(n int64) {
			log.Printf("projected %d events into %d statements in %v; now following new events", n, len(s.lines), time.Since(start).Round(time.Millisecond))
		})
		log.Fatalf("event store: %v", err)
	}()

	http.HandleFunc("GET /statements/{id}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		writeJSON(w, http.StatusOK, s.lines[r.PathValue("id")])
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func (s *statement) apply(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state[e.Account] == nil {
		s.state[e.Account] = &Account{}
	}
	acct := s.state[e.Account]
	if !acct.Apply(e) {
		return
	}
	s.lines[e.Account] = append(s.lines[e.Account], Line{e.Version, e.At, e.Type, e.Amount, acct.Balance})
	log.Printf("statement %s: v%d %s %d, balance %d", e.Account, e.Version, e.Type, e.Amount, acct.Balance)
}

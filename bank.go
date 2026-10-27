package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

// bank is the write side. It turns commands (deposit, withdraw) into events,
// after checking them against the current state, which it rebuilds at start
// by replaying every event in the store.
//
// Kafka cannot append "only if the account is still at version N", so there
// must be exactly one bank writing (one replica, Recreate strategy), and it
// handles one command at a time.
type bank struct {
	mu       sync.Mutex
	accounts map[string]*Account
	writer   *kafka.Writer
	ready    atomic.Bool // false until the replay has caught up
}

func runBank(broker string) {
	b := &bank{
		accounts: map[string]*Account{},
		writer: &kafka.Writer{
			Addr:         kafka.TCP(broker),
			Topic:        topic,
			RequiredAcks: kafka.RequireAll,     // an event is only a fact once Kafka has stored it
			BatchTimeout: 5 * time.Millisecond, // send at once; the default waits up to 1s to batch
		},
	}
	// Kafka and the replay happen in the background, so /ready can answer
	// "not yet" straight away instead of refusing connections.
	go func() {
		ensureTopic(broker)
		start := time.Now()
		err := replay(context.Background(), broker, b.apply, func(n int64) {
			b.ready.Store(true)
			log.Printf("replayed %d events into %d accounts in %v: ready for commands", n, len(b.accounts), time.Since(start).Round(time.Millisecond))
		})
		log.Fatalf("event store: %v", err)
	}()

	http.HandleFunc("POST /accounts/{id}/{command}", b.handle)
	http.HandleFunc("GET /accounts/{id}", b.get)
	http.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if !b.ready.Load() {
			http.Error(w, "waiting for Kafka, then replaying events", http.StatusServiceUnavailable)
		}
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func (b *bank) apply(e Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.account(e.Account).Apply(e)
}

func (b *bank) account(id string) *Account {
	if b.accounts[id] == nil {
		b.accounts[id] = &Account{}
	}
	return b.accounts[id]
}

// handle checks a command against the state, appends the event it produces
// to Kafka, and only then applies it here.
func (b *bank) handle(w http.ResponseWriter, r *http.Request) {
	if !b.ready.Load() {
		http.Error(w, "still replaying events, try again shortly", http.StatusServiceUnavailable)
		return
	}
	// The amount comes as JSON, {"amount": 100}, or as ?amount=100, which is
	// easier to type in any shell.
	var cmd struct{ Amount int64 }
	if q := r.URL.Query().Get("amount"); q != "" {
		cmd.Amount, _ = strconv.ParseInt(q, 10, 64)
	} else {
		json.NewDecoder(r.Body).Decode(&cmd)
	}
	if cmd.Amount <= 0 {
		http.Error(w, `want {"amount": n} or ?amount=n, with n > 0`, http.StatusBadRequest)
		return
	}

	b.mu.Lock() // one command at a time: the check and the append must not interleave
	defer b.mu.Unlock()
	id := r.PathValue("id")
	acct := *b.account(id)
	e := Event{Account: id, Version: acct.Version + 1, Amount: cmd.Amount, At: time.Now().UTC()}
	switch r.PathValue("command") {
	case "deposit":
		e.Type = "Deposited"
	case "withdraw":
		if cmd.Amount > acct.Balance { // rejected: a command can fail, an event cannot
			http.Error(w, fmt.Sprintf("insufficient funds: balance %d", acct.Balance), http.StatusConflict)
			return
		}
		e.Type = "Withdrawn"
	default:
		http.Error(w, "command must be deposit or withdraw", http.StatusNotFound)
		return
	}

	value, _ := json.Marshal(e)
	if err := b.writer.WriteMessages(r.Context(), kafka.Message{Key: []byte(id), Value: value}); err != nil {
		http.Error(w, "event store unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	b.account(id).Apply(e) // the replay will see it too, and skip it: same version
	log.Printf("%s v%d %s %d -> balance %d", id, e.Version, e.Type, e.Amount, b.accounts[id].Balance)
	writeJSON(w, http.StatusCreated, e)
}

func (b *bank) get(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	writeJSON(w, http.StatusOK, b.account(r.PathValue("id")))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

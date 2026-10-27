package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// runDemo plays a short scenario against the bank and the statement, from
// inside the cluster, and narrates it. It needs nothing on the machine
// running it but kubectl: run it as a Job, read it with kubectl logs.
func runDemo(bankURL, statementURL string) {
	log.SetFlags(0)
	suffix := make([]byte, 2)
	rand.Read(suffix)
	alice := "alice-" + hex.EncodeToString(suffix) // new accounts every run, so the numbers are always the same
	bob := "bob-" + hex.EncodeToString(suffix)

	say("Waiting for the bank to be ready (it replays every past event first)...")
	waitFor(bankURL+"/ready", 15*time.Minute)

	say("\n1. Commands go to the bank. Each one it accepts becomes an event in Kafka.")
	command(bankURL, alice, "deposit", 100)
	command(bankURL, alice, "withdraw", 30)
	command(bankURL, bob, "deposit", 50)

	say("\n2. A command can be refused. Then nothing is written: events are facts, and this never happened.")
	command(bankURL, alice, "withdraw", 500)

	say("\n3. The bank's state, rebuilt from the events:")
	say("   GET /accounts/%s  ->  %s", alice, get(bankURL+"/accounts/"+alice))

	say("\n4. The statement service builds its own view from the same events:")
	var lines []Line
	for deadline := time.Now().Add(10 * time.Second); len(lines) < 2 && time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		json.Unmarshal([]byte(get(statementURL+"/statements/"+alice)), &lines)
	}
	for _, l := range lines {
		say("   v%d  %-9s %4d   balance %4d", l.Version, l.Type, l.Amount, l.Balance)
	}

	say(`
Everything above is stored only as events. To see them, and to see the state
come back from them, try:

  kubectl -n event-sourcing exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic account-events --from-beginning --formatter-property print.key=true --timeout-ms 5000
  kubectl -n event-sourcing delete pod -l app=bank
  kubectl -n event-sourcing logs deploy/bank          (replayed N events into M accounts)`)
}

func command(bankURL, account, cmd string, amount int64) {
	body := fmt.Sprintf(`{"amount":%d}`, amount)
	resp, err := http.Post(fmt.Sprintf("%s/accounts/%s/%s", bankURL, account, cmd), "application/json", strings.NewReader(body))
	if err != nil {
		log.Fatalf("   %s %s %d: %v", cmd, account, amount, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	answer := strings.TrimSpace(string(out))
	var e Event
	if resp.StatusCode == http.StatusCreated && json.Unmarshal(out, &e) == nil {
		answer = fmt.Sprintf("event v%d %s %d", e.Version, e.Type, e.Amount)
	}
	say("   %-8s %3d  %-10s ->  %d %s", cmd, amount, account, resp.StatusCode, answer)
}

func get(url string) string {
	resp, err := http.Get(url)
	if err != nil {
		log.Fatalf("   GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return strings.TrimSpace(string(out))
}

// waitFor polls url until it answers 200, saying every 30s what it is still
// waiting for. On a first run, Kafka's image (about 240 MB) may still be
// downloading, which can take minutes.
func waitFor(url string, limit time.Duration) {
	start := time.Now()
	lastSaid := start
	for time.Since(start) < limit {
		status := "the bank is not reachable yet"
		if resp, err := http.Get(url); err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			status = strings.TrimSpace(string(body))
		}
		if time.Since(lastSaid) >= 30*time.Second {
			say("   still waiting after %v (%s). On a first run Kafka's image may still be downloading;", time.Since(start).Round(time.Second), status)
			say("   kubectl -n event-sourcing get pods  shows where things are.")
			lastSaid = time.Now()
		}
		time.Sleep(2 * time.Second)
	}
	log.Fatalf("%s was not ready within %v", url, limit)
}

func say(format string, args ...any) { fmt.Printf(format+"\n", args...) }

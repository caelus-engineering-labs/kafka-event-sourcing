# Event Sourcing with Kafka on Kubernetes

A minimal event-sourced bank. Every change to an account is stored as an
event in Kafka, and the current state is never stored at all: it is
rebuilt, whenever it is needed, by replaying the events.

```
                 commands                       events (key = account)
client ──POST──> bank ──── append ────> Kafka topic "account-events" ──── replay ───> statement ──GET──> client
       <──GET─── (state, rebuilt              retention: forever                    (a read model,
                  from the events)            0: alice Deposited 100                 rebuilt from
                                              1: alice Withdrawn 30                  the same events)
                                              2: bob   Deposited 50
```

About 300 lines of Go, with one dependency
([segmentio/kafka-go](https://github.com/segmentio/kafka-go)), and two YAML
files. It runs on a single-node minikube.

## Layout

| Path | What it is |
|---|---|
| [events.go](events.go) | The `Event`, the `Account` it folds into, and the event store: create the topic, replay it |
| [bank.go](bank.go) | The write side: checks a command against the state, appends the event, applies it |
| [statement.go](statement.go) | A read model: the same events projected into statements |
| [main.go](main.go) | One binary, two roles: `event-sourcing bank` or `event-sourcing statement` |
| [kafka.yaml](kafka.yaml) | One Kafka broker in KRaft mode (no ZooKeeper), on a persistent volume |
| [app.yaml](app.yaml) | The `bank` and `statement` Deployments and Services |
| [Dockerfile](Dockerfile) | A static binary on `scratch` |

## Run it

```sh
minikube start
minikube image build -t event-sourcing:dev .

kubectl apply -f kafka.yaml
kubectl -n event-sourcing rollout status statefulset/kafka
kubectl apply -f app.yaml
kubectl -n event-sourcing rollout status deploy/bank
```

In two other terminals:

```sh
kubectl -n event-sourcing port-forward svc/bank 8080:80
kubectl -n event-sourcing port-forward svc/statement 8081:80
```

## Try it

**Commands** go to the bank. Each one that is accepted becomes an event.

```sh
curl -X POST -d '{"amount":100}' localhost:8080/accounts/alice/deposit    # 201, version 1
curl -X POST -d '{"amount":30}'  localhost:8080/accounts/alice/withdraw   # 201, version 2
curl -X POST -d '{"amount":500}' localhost:8080/accounts/alice/withdraw   # 409 insufficient funds: balance 70
curl -X POST -d '{"amount":50}'  localhost:8080/accounts/bob/deposit      # 201, version 1
curl localhost:8080/accounts/alice                                        # {"balance":70,"version":2}
```

The overdraft is refused and leaves no trace. A command can fail; an event
is a fact that already happened, and cannot.

**The read model** has built statements from the same events:

```sh
curl localhost:8081/statements/alice
# [{"version":1,"type":"Deposited","amount":100,"balance":100,...},
#  {"version":2,"type":"Withdrawn","amount":30,"balance":70,...}]
```

**The event store** is just a Kafka topic. Read it with Kafka's own tools:

```sh
kubectl -n event-sourcing exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic account-events --from-beginning \
  --formatter-property print.key=true --formatter-property print.offset=true --timeout-ms 5000
```

```
Offset:0  alice  {"account":"alice","version":1,"type":"Deposited","amount":100,...}
Offset:1  alice  {"account":"alice","version":2,"type":"Withdrawn","amount":30,...}
Offset:2  bob    {"account":"bob","version":1,"type":"Deposited","amount":50,...}
```

**State is rebuilt, not stored.** Delete the bank: the replacement starts
with nothing, replays the log, and has the same balances.

```sh
kubectl -n event-sourcing delete pod -l app=bank
kubectl -n event-sourcing logs deploy/bank
# replayed 3 events into 2 accounts in 9ms: ready for commands
```

The same goes for the read model (`delete pod -l app=statement`). And for
Kafka itself: its log is on a persistent volume, so after
`delete pod kafka-0` every event is still there.

## What it demonstrates

1. **The log is the database.** The topic keeps every event forever
   (`retention.ms=-1`, `retention.bytes=-1`, set when the app creates it).
   Kafka's usual 7-day retention would silently delete account history.
   Topic auto-creation is off in the broker, so the topic can only come
   from the app, with those settings.
2. **State is a fold over events.** `Account.Apply` is the whole domain
   logic: start at zero, apply each event in order. The bank and the
   statement run the same fold and get the same answer.
3. **One key, one order.** Events are keyed by account ID. Kafka keeps
   messages with the same key in order, so an account's events always
   replay in the order they happened.
4. **Not ready until caught up.** On start the bank replays every event
   that exists, and its readiness probe (`/ready`) fails until it is done.
   Accepting commands earlier would check them against an incomplete
   balance: a withdrawal could pass that should not.
5. **Versions make replays safe.** Every event carries the account's next
   version number. `Apply` skips an event that is not the next version, so
   applying the same event twice changes nothing. The bank applies its own
   event as soon as Kafka has stored it, and skips it again when it reads
   it back from the log.
6. **Read models are disposable.** The statement keeps nothing of its own.
   A new view of the data, such as monthly totals or a fraud score, is a
   new consumer that replays the log from offset 0. No migration is needed.

## Kept simple on purpose

- **One writer.** A real event store can refuse an append if the account is
  no longer at the version the command was checked against (optimistic
  concurrency). Kafka cannot. So there is exactly one `bank` (`replicas: 1`,
  `strategy: Recreate`, so a rollout never runs two), and it handles one
  command at a time. Scaling writers means partitioning the accounts so
  each one has a single owner, or putting a store that supports
  conditional appends (EventStoreDB, or a database table with a unique
  version column) in front of Kafka.
- **One partition, one broker.** That gives one total order of all events,
  and a single `kafka-go` reader can replay all of it. A real cluster has
  several partitions and 3 brokers with a replication factor of 3.
- **Replay from the start, every time.** Fine for thousands of events.
  With millions, services keep **snapshots** (the state as of offset N)
  and replay only what came after.
- **No schema evolution.** Events are JSON. A long-lived event store needs
  a plan for changing event shapes without breaking old events, such as
  versioned event types or a schema registry.
- **In-memory read model.** A real projection writes to a database and
  records the offset it reached, so a restart resumes rather than replays.

## Clean up

```sh
kubectl delete namespace event-sourcing   # the PersistentVolumeClaim and every event go with it
```

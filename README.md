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

About 300 lines of Go for the services (plus a 100-line demo), with one
dependency ([segmentio/kafka-go](https://github.com/segmentio/kafka-go)),
and four short YAML files. It runs on any local Kubernetes.

## Quick start

You need a Kubernetes cluster and `kubectl`. Nothing else: no Go, no
Docker build, no GitHub account. Any local cluster works: Docker Desktop
(Settings > Kubernetes > Enable), Rancher Desktop, OrbStack, minikube,
kind or k3d.

The same five commands work in PowerShell, cmd, bash and zsh:

```sh
git clone https://github.com/caelus-engineering-labs/kafka-event-sourcing.git
cd kafka-event-sourcing
kubectl apply -f k8s/
kubectl -n event-sourcing wait --for=condition=complete job/demo --timeout=15m
kubectl -n event-sourcing logs job/demo
```

Without git, use **Code > Download ZIP** on the GitHub page and unzip it.

`kubectl apply -f k8s/` creates everything in one go: Kafka, the two
services, and a `demo` Job that plays a short scenario against them from
inside the cluster. The first run downloads Kafka's image (about 240 MB),
so the `wait` can take a few minutes. After that, it takes under a minute.
The demo's log tells you what it is doing:

```
Waiting for the bank to be ready (it replays every past event first)...

1. Commands go to the bank. Each one it accepts becomes an event in Kafka.
   deposit  100  alice-e5b4 ->  201 event v1 Deposited 100
   withdraw  30  alice-e5b4 ->  201 event v2 Withdrawn 30
   deposit   50  bob-e5b4   ->  201 event v1 Deposited 50

2. A command can be refused. Then nothing is written: events are facts, and this never happened.
   withdraw 500  alice-e5b4 ->  409 insufficient funds: balance 70

3. The bank's state, rebuilt from the events:
   GET /accounts/alice-e5b4  ->  {"balance":70,"version":2}

4. The statement service builds its own view from the same events:
   v1  Deposited  100   balance  100
   v2  Withdrawn   30   balance   70
```

Each run uses new account names (`alice-e5b4`, with a random suffix), so
the numbers are always the same. To run it again:

```sh
kubectl -n event-sourcing delete job demo
kubectl apply -f k8s/30-demo.yaml
kubectl -n event-sourcing logs -f job/demo
```

### See the events, and the state coming back from them

The event store is a Kafka topic. Read it with Kafka's own tools:

```sh
kubectl -n event-sourcing exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic account-events --from-beginning --formatter-property print.key=true --timeout-ms 5000
```

```
alice-e5b4  {"account":"alice-e5b4","version":1,"type":"Deposited","amount":100,...}
alice-e5b4  {"account":"alice-e5b4","version":2,"type":"Withdrawn","amount":30,...}
bob-e5b4    {"account":"bob-e5b4","version":1,"type":"Deposited","amount":50,...}
```

The bank stores no state, only events. Delete it, and the replacement
rebuilds every balance from the log:

```sh
kubectl -n event-sourcing delete pod -l app=bank
kubectl -n event-sourcing logs deploy/bank
```

```
replayed 3 events into 2 accounts in 11ms: ready for commands
```

The same goes for the statement service (`delete pod -l app=statement`),
and for Kafka itself: its log is on a persistent volume, so after
`kubectl -n event-sourcing delete pod kafka-0` every event is still there.

### Try your own commands

```sh
kubectl -n event-sourcing port-forward svc/bank 8080:80
```

Then, in another terminal (in PowerShell, type `curl.exe` rather than `curl`):

```sh
curl -X POST "http://localhost:8080/accounts/carol/deposit?amount=100"
curl -X POST "http://localhost:8080/accounts/carol/withdraw?amount=30"
curl http://localhost:8080/accounts/carol
```

Or simply open http://localhost:8080/accounts/carol in a browser. The
statement service works the same way on `svc/statement`, at
`/statements/<account>`.

### If something does not start

- `kubectl -n event-sourcing get pods` shows where things are. On a first
  run, `kafka-0` is usually still pulling its image.
- Kafka keeps its log on a PersistentVolume, so the cluster needs a
  default StorageClass. Every cluster listed above has one. Check with
  `kubectl get storageclass`. On MicroK8s, run
  `microk8s enable hostpath-storage` first.
- Kafka needs about 1 GB of memory. Docker Desktop's default is enough.

### Building the image yourself

The manifests use a prebuilt public image,
`ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0`, for both
amd64 and arm64. Pulling it needs no account. If your network cannot reach
ghcr.io, build it from this folder under the same name, then apply as
above. Kubernetes uses a local image before trying to pull one.

| Cluster | Build (and load) the image |
|---|---|
| Docker Desktop, OrbStack, Rancher Desktop (dockerd) | `docker build -t ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0 .` (they share Docker's images) |
| Rancher Desktop (containerd) | `nerdctl --namespace k8s.io build -t ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0 .` |
| minikube | `minikube image build -t ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0 .` |
| kind | `docker build -t ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0 .` then `kind load docker-image ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0` |
| k3d | `docker build -t ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0 .` then `k3d image import ghcr.io/caelus-engineering-labs/kafka-event-sourcing:1.0.0` |

The build happens inside Docker, so Go does not need to be installed.

## Layout

| Path | What it is |
|---|---|
| [events.go](events.go) | The `Event`, the `Account` it folds into, and the event store: create the topic, replay it |
| [bank.go](bank.go) | The write side: checks a command against the state, appends the event, applies it |
| [statement.go](statement.go) | A read model: the same events projected into statements |
| [demo.go](demo.go) | The `demo` Job: plays a scenario against both and narrates it |
| [main.go](main.go) | One binary, three roles: `bank`, `statement` or `demo` |
| [k8s/](k8s) | The manifests, numbered so `kubectl apply -f k8s/` creates them in order: namespace, Kafka, the two services, the demo Job |
| [Dockerfile](Dockerfile) | A static binary on `scratch` |
| [.github/workflows/image.yml](.github/workflows/image.yml) | Tests every push; on a `v*` tag, builds the image for amd64 and arm64 and publishes it |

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

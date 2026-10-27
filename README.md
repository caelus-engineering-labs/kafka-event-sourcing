# Event Sourcing with Kafka

Ten years of payroll for 100 employees, kept the event-sourcing way. Every
hire, raise and monthly payment is an event in a Kafka topic, and nothing
else is stored. Salaries, totals, histories, and even the payroll as it
was on a past date are all worked out by replaying the events.

```
salaries produce ──> Kafka topic "salary-events" ──> salaries report
  2015-01 ... 2024-12        13,167 events,               replays them all
  100 employees,             kept forever                 into tables
  month by month
```

Kafka runs in Docker Compose. The Go program is about 400 lines, with one
dependency ([segmentio/kafka-go](https://github.com/segmentio/kafka-go)).

## Run the demo

You need **Docker** with Compose v2 (Docker Desktop, OrbStack, Rancher
Desktop or Docker Engine), and nothing else: Go is not needed, because the
program is built inside Docker.

```sh
git clone https://github.com/caelus-engineering-labs/kafka-event-sourcing.git
cd kafka-event-sourcing
./demo.sh          # or ./demo.sh 2019: any year from 2015 to 2024, shown month by month
```

On Windows, run `./demo.sh` from **Git Bash** or **WSL**. No GitHub account
is needed; without git, use **Code > Download ZIP** on the GitHub page.

The script:

1. starts Kafka from a clean slate (`docker compose up --wait`);
2. builds the Go program in Docker;
3. writes 10 years of events, month by month, with a line per year;
4. shows the raw events inside Kafka, with Kafka's own console consumer;
5. replays every event and prints the report, ending with every
   employee's salary for each month of the chosen year;
6. writes every employee's salary for all 120 months to
   `salaries-by-month.csv`, to open in Excel or any spreadsheet.

The first run downloads Kafka and Go, which takes a few minutes. After
that, the whole demo takes about 20 seconds. The simulation is seeded, so
every run produces the same numbers.

## What you will see

**Writing the events**, a year at a time:

```
  year  salaries paid   raises  promotions  events total
  2015          1,200      100           6         1,406
  2016          1,200      100           3         2,709
  ...
  2024          1,200      100           7        13,167
```

**Inside Kafka**, they are just keyed messages in a topic:

```
E001  {"type":"Hired","employee":"E001","month":"2015-01","name":"Aarav Sharma","dept":"Engineering","salary":106700}
E001  {"type":"SalaryPaid","employee":"E001","month":"2015-01","amount":106700}
...
E100  {"type":"SalaryPaid","employee":"E100","month":"2024-12","amount":92700}
```

**The report** replays all 13,167 events (in about 100 ms) and prints seven
tables:

```
Replayed 13,167 events from Kafka in 104ms. Everything below is worked out from them alone.

PAYROLL BY YEAR
  year  employees  total paid (INR)  average monthly salary  annual raises  promotions
  ----  ---------  ----------------  ----------------------  -------------  ----------
  2015        100        96,427,800                  80,356            100           6
  ...
  2024        100       209,883,300                 174,902            100           7
  all                 1,465,919,700

TOP 10 EARNERS, 2015 TO 2024
   #  employee  name          department   starting salary  salary now  growth  total paid
  --  --------  ------------  -----------  ---------------  ----------  ------  ----------
   1  E081      Aarav Patel   Engineering          120,200     419,800   +249%  32,462,400
  ...

SALARY HISTORY OF E009, Arjun Menon (HR): THE BIGGEST GROWTH
    month  event                   monthly salary  change
  -------  ----------------------  --------------  ------
  2015-01  Hired                           57,200
  2015-04  Raised (annual review)          63,500  +11.0%
  2015-10  Raised (promotion)              75,600  +19.1%
  ...

TIME TRAVEL: THE PAYROLL AS IT WAS (each row replays only the events up to that month)
    as of  employees  monthly payroll  average salary  highest salary   paid to date
  -------  ---------  ---------------  --------------  --------------  -------------
  2015-01        100        7,550,400          75,504         137,500      7,550,400
  2020-03        100       11,660,900         116,609         256,700    609,819,600
  2024-12        100       17,950,300         179,503         419,800  1,465,919,700

MONTHLY SALARIES, 2024, EVERY EMPLOYEE (* = a raise took effect that month)
  employee  name                   Jan       Feb       Mar       Apr       May  ...       Dec
  --------  ----------------  --------  --------  --------  --------  --------  ...  --------
  E001      Aarav Sharma      246,400   246,400   246,400   261,200*  261,200   ...  261,200
  E002      Diya Iyer         112,600   112,600   112,600   120,500*  120,500   ...  120,500
  ...       (all 100 employees)
  E100      Tara Reddy         83,500    83,500    83,500    92,700*   92,700   ...   92,700
```

The other two tables count the events by type and break down the payroll
by department. The monthly table is 14 columns wide, so widen the terminal
window if it wraps.

**Every employee, every month** goes to `salaries-by-month.csv`: a row per
employee, a column per month from 2015-01 to 2024-12 (100 x 120 salaries),
plain numbers ready for a spreadsheet:

```
employee,name,department,2015-01,2015-02, ... ,2024-11,2024-12
E001,Aarav Sharma,Engineering,106700,106700, ... ,261200,261200
E002,Diya Iyer,Sales,58700,58700, ... ,120500,120500
```

Kafka keeps running after the demo:

```sh
docker compose run --rm salaries report -year 2017      # replay everything again, 2017 month by month
docker compose run --rm -T salaries csv > salaries.csv  # every salary, every month, as CSV
docker compose down --volumes                           # stop Kafka and delete the events
```

## The events

| Event | When | Carries |
|---|---|---|
| `Hired` | January 2015, for all 100 | name, department, starting monthly salary |
| `Raised` | every April (annual review, +3% to +12%), and for about 6% of people each October (promotion, +15% to +25%) | the new monthly salary, and why |
| `SalaryPaid` | every month, for everyone | the amount paid |

Every event is keyed by employee ID (`E001` ... `E100`). They are written
in month order to a topic with retention switched off.

## What it demonstrates

1. **The log is the database.** The topic keeps every event forever
   (`retention.ms=-1`). Kafka's default would delete them after 7 days. The
   broker's topic auto-creation is off, so the topic can only come from
   the program, with those settings.
2. **State is a fold over events.** [`fold`](report.go) starts with nobody
   and applies each event in turn: `Hired` creates an employee, `Raised`
   changes their salary, `SalaryPaid` adds to what they have been paid.
   That one function is all the domain logic the report needs. Every table
   is built from what it returns.
3. **Time travel comes for free.** To see the payroll as it was in March
   2020, replay only the events up to March 2020. A database that stores
   only current salaries cannot answer that question; an event log can
   answer it for any month.
4. **History is never lost.** "Salary now" and "salary history" come from
   the same events. A raise does not overwrite the old salary; it is
   another event on top.
5. **New views need no migration.** The department breakdown, the top
   earners, the time-travel table and the month-by-month grid are four
   different views of the same events. Adding another is a new function
   over the same replay. The monthly grid was added after the events were
   written, and needed nothing from them that was not already there.

## Layout

| Path | What it is |
|---|---|
| [events.go](events.go) | The `Event` type and the event store: create the topic, read it back from the start |
| [produce.go](produce.go) | The simulation: 100 employees, 120 months, written to Kafka as they happen |
| [report.go](report.go) | `fold`, which turns events into state, and the tables built from it |
| [monthly.go](monthly.go) | Every employee's salary month by month: one year as a table, all 120 months as CSV |
| [main.go](main.go) | `salaries produce`, `salaries report [-year 2024]` or `salaries csv` |
| [compose.yaml](compose.yaml) | Kafka (one broker, KRaft mode) and the program |
| [demo.sh](demo.sh) | The demo, start to finish |
| [Dockerfile](Dockerfile) | Builds and tests the program, then puts the static binary on `scratch` |

## Running the pieces yourself

```sh
docker compose up -d --wait kafka
docker compose run --rm salaries produce -pace 20ms
docker compose run --rm salaries report
```

With Go installed, the program can also run on your machine, against Kafka
on `localhost:9094`:

```sh
go run . report
```

`produce` adds a whole new 10 years every time it runs. The demo starts
from an empty Kafka each time (`docker compose down --volumes`), so the
numbers stay the same.

## Kept simple on purpose

- **One partition.** All events are in one order, so a single reader can
  replay them and the months come out in sequence. A real system would use
  several partitions, keyed by employee, and order events per employee.
- **Replay from the start, every time.** Fine for 13,000 events, which
  replay in about 100 ms. With millions, a report would start from a
  **snapshot** (the state as of some month) and replay only what came
  after.
- **No volume for Kafka.** Its data lives in the container, and
  `docker compose down --volumes` deletes it. The demo does that on
  purpose, to start clean each time.
- **No concurrency control.** Only `produce` writes, one month at a time.
  With several writers, Kafka cannot refuse a conflicting event the way a
  dedicated event store can.
- **No schema evolution.** Events are JSON. A long-lived store needs a plan
  for changing event shapes without breaking old ones.

## Earlier version

Tag [`v1.0.0`](https://github.com/caelus-engineering-labs/kafka-event-sourcing/tree/v1.0.0)
is the previous design: an event-sourced bank account service on
Kubernetes, with a write side, a read model and a demo Job.

#!/usr/bin/env bash
# Event sourcing with Kafka, start to finish:
#   1. start Kafka in Docker Compose, from a clean slate
#   2. build the Go program (inside Docker: Go need not be installed)
#   3. write 10 years of salary events for 100 employees, month by month
#   4. look at the raw events in Kafka
#   5. replay every event and print the results as tables, ending with every
#      employee's salary for each month of one year
#   6. write every employee's salary for all 120 months to salaries-by-month.csv
#
# Usage: ./demo.sh [year]   the year to show month by month, 2015-2024 (default 2024)
#
# Needs only Docker with Compose v2. On Windows, run it from Git Bash or WSL.
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1 # Git Bash on Windows: do not rewrite /opt/kafka/... paths
year=${1:-2024}
if [[ ! $year =~ ^20(1[5-9]|2[0-4])$ ]]; then
  echo "usage: $0 [year]   where year is 2015 to 2024 (default 2024)" >&2
  exit 2
fi

step() { printf '\n==== %s ====\n\n' "$*"; }
compose() { docker compose --progress quiet "$@"; } # without Compose's own progress lines
kafka_tool() { docker compose exec -T kafka "/opt/kafka/bin/$@"; }

if ! docker compose version >/dev/null 2>&1; then
  echo "This needs Docker with Compose v2 (the 'docker compose' command). See https://docs.docker.com/get-docker/" >&2
  exit 1
fi

step "1. Start Kafka (docker compose), from a clean slate"
compose down --volumes --remove-orphans >/dev/null 2>&1 || true
compose up --detach --wait kafka
echo "Kafka is up: $(docker compose ps --format '{{.Image}}, {{.Status}}' kafka)"

step "2. Build the Go program"
compose build salaries
echo "built (the first run downloads Go and the program's modules, which takes a minute or two)."

step "3. Write 10 years of salary events (2015-2024) for 100 employees, month by month"
compose run --rm --no-deps salaries produce -pace 15ms

step "4. A look inside Kafka: the events are just messages in a topic"
count=$(kafka_tool kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic salary-events | cut -d: -f3)
echo "topic salary-events holds $count events. The first 3 and the last 3 (key, then value):"
echo
kafka_tool kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic salary-events \
  --partition 0 --offset 0 --max-messages 3 --formatter-property print.key=true 2>/dev/null
echo "..."
kafka_tool kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic salary-events \
  --partition 0 --offset $((count - 3)) --max-messages 3 --formatter-property print.key=true 2>/dev/null

step "5. Replay every event and report"
echo "(the last table is 14 columns wide: widen the terminal window if it wraps)"
compose run --rm --no-deps salaries report -year "$year"

step "6. Every employee, every month: all 120 months in a spreadsheet"
compose run --rm --no-deps -T salaries csv > salaries-by-month.csv
echo "wrote salaries-by-month.csv: $(($(wc -l < salaries-by-month.csv) - 1)) employees x $(($(head -1 salaries-by-month.csv | tr ',' '\n' | wc -l) - 3)) months. Open it in Excel, or:"
echo
# The first two and the last two of the 120 month columns.
awk -F, 'NR <= 4 { printf "  %s,%s,%s,%s,%s, ... ,%s,%s\n", $1, $2, $3, $4, $5, $(NF-1), $NF }' salaries-by-month.csv
echo "  ..."

cat <<'DONE'

Kafka is still running, with every event in it. Try:
  ./demo.sh 2019                              (or any year 2015-2024) to see that year month by month
  docker compose run --rm salaries report     replay them all again
  docker compose down --volumes               stop Kafka and delete the events
DONE

#!/usr/bin/env bash
# Runs one GoFlow load test on an empty goflow-load database and saves the results.
# Works on Linux, macOS, and Windows (Git Bash or WSL).
#
# Usage:
#   ./loadtest/run.sh <smoke|seed|stress|steady> [k6 options...]
#
# Examples:
#   ./loadtest/run.sh smoke
#   ./loadtest/run.sh seed -e JOBS=20000
#   ./loadtest/run.sh stress -e MAX_RATE=500
#   ./loadtest/run.sh steady -e RATE=100 -e DURATION=10m
#
# Start GoFlow first, pointed at goflow-load (not the goflow database in .env):
#   GOFLOW_DSN="host=localhost port=5432 user=goflow password=goflow dbname=goflow-load sslmode=disable" \
#     go run ./cmd/goflow
#
# Steps:
#   1. Create goflow-load if it is missing. No other database is ever touched.
#   2. Check GoFlow is up and writes to goflow-load, and that no job is running.
#   3. Empty the jobs table.
#   4. Run the k6 script for the test.
#   5. Wait until no job is pending or running.
#   6. Run results.sql and save it, with the k6 output, to loadtest/out/.
#
# Environment:
#   BASE_URL        GoFlow URL (default http://localhost:8080)
#   DRAIN_TIMEOUT   seconds to wait for workers after k6 ends (default 600)
#
# Exits with k6's exit code: 0 = all thresholds passed, 99 = a threshold failed.
set -euo pipefail

# The only database this script may empty. Never change this to goflow or
# goflow-test: the first holds app data and the second the integration tests.
readonly DB=goflow-load

BASE_URL=${BASE_URL:-http://localhost:8080}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-600}

usage() {
  echo "usage: $0 <smoke|seed|stress|steady> [k6 options...]" >&2
  exit 2
}

[ $# -ge 1 ] || usage
test_name=$1
shift
case "$test_name" in
  smoke) script=smoke.js ;;
  seed) script=seed.js ;;
  stress) script=submit.js ;;
  steady) script=steady.js ;;
  *) usage ;;
esac

die() {
  echo "error: $*" >&2
  exit 1
}

cd "$(dirname "$0")/.."

# --- tools
for tool in docker curl; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done
if command -v k6 >/dev/null; then
  K6=k6
elif [ -x "/c/Program Files/k6/k6.exe" ]; then # Git Bash, k6 installed by winget
  K6="/c/Program Files/k6/k6.exe"
else
  die "k6 is not installed. See https://grafana.com/docs/k6/latest/set-up/install-k6/"
fi

# psql_on <database> <sql>: run one statement and print the bare result.
psql_on() {
  docker compose -f compose.yaml exec -T postgres \
    psql -U goflow -d "$1" -v ON_ERROR_STOP=1 -tAc "$2" | tr -d '\r'
}
sql() { psql_on "$DB" "$1"; }

open_jobs() { sql "SELECT count(*) FROM jobs WHERE status IN ('pending', 'running')"; }

# --- 1. make sure goflow-load exists
if [ "$(psql_on goflow "SELECT count(*) FROM pg_database WHERE datname = '$DB'")" != 1 ]; then
  echo "Creating database $DB..."
  psql_on goflow "CREATE DATABASE \"$DB\"" >/dev/null
  die "Created $DB. Now start GoFlow with dbname=$DB so it creates the tables, then run this again."
fi

# --- 2. GoFlow must be up, idle, and writing to goflow-load
curl -fsS --max-time 5 "$BASE_URL/health" >/dev/null ||
  die "GoFlow is not reachable at $BASE_URL. Start it with GOFLOW_DSN pointing at dbname=$DB."

[ "$(sql "SELECT to_regclass('public.jobs') IS NOT NULL")" = t ] ||
  die "$DB has no jobs table, so GoFlow is not using it. Restart GoFlow with dbname=$DB."

running=$(sql "SELECT count(*) FROM jobs WHERE status = 'running'")
[ "$running" = 0 ] || die "$running job(s) are running in $DB. Wait for them to finish, then run again."

echo "Checking that GoFlow writes to $DB..."
probe=$(curl -fsS --max-time 5 -H 'Content-Type: application/json' \
  -d '{"type":"sleep","payload":{"duration_ms":0}}' "$BASE_URL/jobs")
probe_id=$(printf '%s' "$probe" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
[ -n "$probe_id" ] || die "could not read the job id from POST /jobs: $probe"
[ "$(sql "SELECT count(*) FROM jobs WHERE id = '$probe_id'")" = 1 ] ||
  die "GoFlow is writing to a different database (probe job $probe_id is not in $DB). Restart GoFlow with dbname=$DB."
for _ in $(seq 1 20); do # the probe takes at most one poll interval (500 ms)
  [ "$(open_jobs)" = 0 ] && break
  sleep 0.5
done
[ "$(open_jobs)" = 0 ] || die "the probe job did not finish. Are GoFlow's workers running?"

# --- 3. empty the table
echo "Emptying jobs in $DB..."
sql "TRUNCATE jobs" >/dev/null

# --- 4. run k6
mkdir -p loadtest/out
report="loadtest/out/$(date +%Y%m%d-%H%M%S)-$test_name.txt"
{
  echo "test:     $test_name ($script)"
  echo "k6 args:  $*"
  echo "base url: $BASE_URL"
  echo "database: $DB"
  echo "started:  $(date '+%Y-%m-%d %H:%M:%S')"
  echo
} >"$report"

echo "Running k6 $test_name..."
set +e
"$K6" run --no-color -e "BASE_URL=$BASE_URL" "$@" "loadtest/$script" 2>&1 | tee -a "$report"
k6_exit=${PIPESTATUS[0]}
set -e

# --- 5. wait for the workers to finish what is left
echo "Waiting for workers to finish remaining jobs..."
deadline=$((SECONDS + DRAIN_TIMEOUT))
open=$(open_jobs)
while [ "$open" != 0 ] && [ "$SECONDS" -lt "$deadline" ]; do
  echo "  $open job(s) still pending or running"
  sleep 2
  open=$(open_jobs)
done
[ "$open" = 0 ] || echo "warning: $open job(s) still open after ${DRAIN_TIMEOUT}s; results are partial." | tee -a "$report" >&2

# --- 6. results
{
  echo
  echo "==================== results.sql ===================="
  docker compose -f compose.yaml exec -T postgres psql -U goflow -d "$DB" <loadtest/results.sql | tr -d '\r'
} | tee -a "$report"

echo
echo "k6 exit code: $k6_exit (0 = all thresholds passed, 99 = a threshold failed)"
echo "Saved to $report"
exit "$k6_exit"

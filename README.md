# GoFlow

GoFlow is a small distributed job execution engine built in Go. The API accepts job submissions and reports job state; workers claim jobs from a shared store, run them, and record the result. PostgreSQL is both the job store and the coordination point between workers.

## Features

- Submit and inspect jobs through a small HTTP API
- Store jobs in memory or in PostgreSQL
- Run a configurable number of in-process workers that poll the shared store
- Claim jobs atomically with `FOR UPDATE SKIP LOCKED`, so concurrent workers never take the same job
- Hold each claim with a renewable lease, and recover jobs whose worker stopped renewing
- Reject completions from a worker that no longer holds the lease
- Retry failed jobs with exponential backoff and move them to `dead_letter` after the last attempt
- Support `sleep` and `compute` workloads

## How it works

Workers claim pending jobs from the store every 500 ms. Each claim takes a 30-second lease, which the worker renews every 10 seconds while the job runs. If a worker crashes or stalls, its lease expires and the recovery loop puts the job back to `pending`.

A failed or expired job is retried after 1 s, 2 s, 4 s, 8 s, and then 16 s at most. After `max_attempts` (3 by default) it moves to `dead_letter`.

```
pending ──claim──► running ──ok──► succeeded
   ▲                  │
   └──retry (backoff)─┤ fail / lease expired
                      └── attempts ≥ max ──► dead_letter
```

The API and the workers currently run in the same process.

## Quick start

Run the unit tests (no database needed):

```bash
go test ./...
```

GoFlow uses in-memory storage when `GOFLOW_DSN` is unset, so `go run ./cmd/goflow` works without a database.

### With PostgreSQL

1. Start PostgreSQL:

   ```bash
   docker compose up -d postgres
   ```

   On the first start, the databases are created automatically (see [Databases](#databases)).

2. Create a local `.env` from the example (PowerShell):

   ```powershell
   Copy-Item .env.example .env
   ```

3. Start GoFlow:

   ```powershell
   go run ./cmd/goflow
   ```

GoFlow listens on `:8080`.

## Formatting and linting

[golangci-lint](https://golangci-lint.run) formats the code (gofmt, goimports) and runs the linters configured in [.golangci.yml](.golangci.yml). Set it up once per clone:

```bash
make tools   # install golangci-lint
make hooks   # format and lint staged Go files before each commit
```

| Command | What it does |
|---|---|
| `make fmt` | Rewrite every Go file in the standard format |
| `make lint` | Report formatting and lint problems |
| `make lint-fix` | Apply the fixes the linters can make |
| `make check` | Lint, then run the tests |

In VS Code, [.vscode/settings.json](.vscode/settings.json) formats and organizes imports on save. [.gitattributes](.gitattributes) and [.editorconfig](.editorconfig) keep LF line endings and the same indentation on every OS.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `GOFLOW_DSN` | unset (in-memory storage) | PostgreSQL connection string |
| `GOFLOW_WORKERS` | `4` | Number of worker goroutines |

Settings are loaded from `.env` in the current directory. Variables already set in the process environment take precedence.

## API

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Returns `{"status":"ok"}` |
| `POST` | `/jobs` | Submit a job |
| `GET` | `/jobs` | List jobs, newest first; filter with `?status=pending` |
| `GET` | `/jobs/{id}` | Get one job |

Submit a job:

```bash
curl -X POST localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"type": "compute", "payload": {"value": 20}}'
```

| Type | Payload | Result |
|---|---|---|
| `sleep` | `{"duration_ms": 500}` | Waits for the given time |
| `compute` | `{"value": 20}` | Fibonacci number of `value` (capped at 40) |

## Databases

On the first start (empty `postgres_data` volume), [scripts/init-db.sh](scripts/init-db.sh) creates two databases and applies every migration in `migrations/` to both:

| Database | Used by |
|---|---|
| `goflow` | the application (`.env`) |
| `goflow-test` | the integration tests (`.env.test`) |

The init script does not run again on an existing volume. If your volume was created before this script existed, create the test database once by hand (PowerShell):

```powershell
docker compose exec -T postgres psql -U goflow -d goflow -c 'CREATE DATABASE "goflow-test";'
Get-Content -Raw .\migrations\001_create_jobs.sql |
  docker compose exec -T postgres psql -U goflow -d goflow-test
```

To delete all jobs but keep the tables:

```bash
docker compose exec -T postgres psql -U goflow -d goflow -c "TRUNCATE jobs;"
docker compose exec -T postgres psql -U goflow -d goflow-test -c "TRUNCATE jobs;"
```

To rebuild both databases from scratch, run `docker compose down -v` and start again. This deletes all local data.

## PostgreSQL integration tests

The PostgreSQL integration tests read `GOFLOW_DSN` from `.env.test` (not `.env`). Keep this file local and point it at the `goflow-test` database; never point it at the application's or production database. The tests create and delete jobs, and recover every expired job in that database. They are skipped when `.env.test` is absent.

Create `.env.test` in the repository root:

```dotenv
GOFLOW_DSN=host=localhost port=5432 user=goflow password=goflow dbname=goflow-test sslmode=disable
```

`.env.test` is ignored by Git. Run the integration tests with:

```powershell
go test ./internal/store -run "TestPostgres" -count=1 -v
```

The tests cover stale completions:

- `TestPostgresRejectsStatusUpdateWithExpiredLeaseBeforeRecovery` expires a lease before recovery and verifies PostgreSQL rejects the old holder's update.
- `TestPostgresRejectsStaleWriteFromEarlierAttemptWithSameLeaseOwner` has a second claim reuse the same lease owner and verifies the earlier attempt cannot finish the job.

## Known issues

- **Stale writes from a reused lease owner are accepted.** Worker IDs are built from the process ID and worker index (`goflow-<pid>-<n>`). In containers GoFlow runs as PID 1, so worker IDs repeat across containers. Status updates check only the lease owner, not the attempt, so a stalled worker can finish a job that another container has already reclaimed. `TestPostgresRejectsStaleWriteFromEarlierAttemptWithSameLeaseOwner` reproduces this and fails until the fix lands: use `attempt_count` as a fencing token and make worker IDs unique.

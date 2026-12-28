# GoFlow

GoFlow is a small distributed job execution engine built in Go. The API accepts job submissions and reports job state. Workers claim jobs from a shared store, run them, and record the result. PostgreSQL is both the job store and the coordination point between workers, so any number of GoFlow processes can share one database.

## Features

- Submit and inspect jobs through a small HTTP API
- Retry a submission safely with an `Idempotency-Key` header
- Store jobs in memory or in PostgreSQL
- Run a configurable number of workers that poll the shared store
- Claim jobs atomically with `FOR UPDATE SKIP LOCKED`, so concurrent workers never take the same job
- Hold each claim with a renewable lease, and recover jobs whose worker stopped renewing
- Reject late writes from a worker that lost its lease, using the attempt number as a fencing token
- Retry failed jobs with exponential backoff, and move them to `dead_letter` after the last attempt
- Shut down gracefully on `SIGINT`/`SIGTERM`
- Support `sleep` and `compute` workloads

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|HTTP| api[API handler]
    subgraph proc[GoFlow process]
        api --> svc[job.Service]
        workers[Workers ×N] --> svc
        recovery[Recovery loop] --> svc
        svc --> store{{JobStore}}
    end
    store --> mem[(In-memory)]
    store --> pg[(PostgreSQL)]
```

| Package | Responsibility |
|---|---|
| [cmd/goflow](cmd/goflow/main.go) | Loads config, picks the store, and starts the HTTP server and workers |
| [internal/api](internal/api/handler.go) | HTTP routes for submitting and reading jobs |
| [internal/job](internal/job/) | `Job` model, state transitions, retry policy, `Service`, and job execution |
| [internal/store](internal/store/) | `JobStore` implementations: in-memory and PostgreSQL |
| [internal/worker](internal/worker/poller.go) | Polling workers, lease renewal, and the recovery loop |

The state transitions in [internal/job/transitions.go](internal/job/transitions.go) are pure functions. Both stores use them, so retry and dead-letter rules live in one place.

### Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: POST /jobs
    pending --> running: claim (attempt + 1, lease 30 s)
    running --> running: renew lease (every 10 s)
    running --> succeeded: job finished
    running --> pending: failed or lease expired, attempts left
    running --> dead_letter: failed or lease expired, no attempts left
    succeeded --> [*]
    dead_letter --> [*]
```

1. **Claim.** Every 500 ms, each idle worker claims the oldest `pending` job whose retry time has passed. The claim sets the job to `running`, takes a 30-second lease, and increments `attempt_count`. All of this happens in one SQL statement, using `FOR UPDATE SKIP LOCKED`.
2. **Renew.** While the job runs, the worker extends its lease every 10 seconds.
3. **Finish.** The worker records the result. The write succeeds only if the worker still holds the lease (see below).
4. **Recover.** A recovery loop finds `running` jobs whose lease has passed, which means the worker crashed or stalled, and treats them as failed attempts.
5. **Retry or dead-letter.** A failed attempt is retried after 1 s, 2 s, 4 s, 8 s, and then 16 s at most. After `max_attempts` (3 by default) the job moves to `dead_letter`.

### Leases and fencing

A lease alone can't stop a stalled worker from writing late. The worker may wake up after its lease has expired and the job has been given to another worker. GoFlow guards every status update with a conditional `UPDATE`. The row changes only if all of these still hold:

- the job is `running`;
- `lease_owner` matches the writer;
- `attempt_count` matches the attempt the writer claimed (the fencing token);
- the lease has not expired.

If no row matches, the write is rejected and the current holder's work is kept.

Each worker's lease owner ID is `<hostname>-<uuid>-<index>`. The ID is unique per process, so it stays unique across containers, which all run as PID 1.

## Quick start

Run the unit tests (no database needed):

```bash
go test ./...
```

GoFlow uses in-memory storage when `GOFLOW_DSN` is unset, so this works without a database:

```bash
go run ./cmd/goflow
```

GoFlow listens on `:8080`.

### With PostgreSQL

1. Start PostgreSQL:

   ```bash
   docker compose up -d postgres
   ```

   This creates the `goflow` database, plus `goflow-test` for the integration tests. Neither has tables yet.

2. Create a local `.env` from the example (PowerShell):

   ```powershell
   Copy-Item .env.example .env
   ```

3. Start GoFlow:

   ```powershell
   go run ./cmd/goflow
   ```

   GoFlow creates and updates its tables on startup. See [Migrations](#migrations).

### Migrations

The SQL files in [migrations/](migrations/) are compiled into the binary. Each time GoFlow opens PostgreSQL, it applies every file in name order, in one transaction. A PostgreSQL advisory lock makes processes that start at the same moment take turns. You don't need to run `psql`.

All files run on every startup, so each one must be idempotent: use `CREATE ... IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`, and so on. Name new files with the next number, such as `003_add_priority.sql`.

The database user in `GOFLOW_DSN` needs permission to create and alter tables.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `GOFLOW_DSN` | unset (in-memory storage) | PostgreSQL connection string |
| `GOFLOW_WORKERS` | `8` | Number of worker goroutines |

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

### Safe retries

If a `POST /jobs` response is lost, the client can't tell whether the job was saved. To retry without creating a second job, send an `Idempotency-Key` header and reuse the same value for every retry of that submission:

```bash
curl -X POST localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 5f0c2b1e-report-42" \
  -d '{"type": "compute", "payload": {"value": 20}}'
```

| Request | Response |
|---|---|
| No key, or a new key | `201` and a new job |
| Known key, same type and payload | `200` and the existing job in its current state |
| Known key, different type or payload | `409` |
| Key longer than 255 bytes | `400` |

Keys are shared by all clients and never expire. To run a `dead_letter` job again, submit it with a new key.

The key prevents duplicate submissions, not duplicate execution: a job can still run more than once if its worker crashes or loses its lease.

## Databases

| Database | Used by |
|---|---|
| `goflow` | the application (`.env`) |
| `goflow-test` | the PostgreSQL integration tests (`.env.test`) |

Docker Compose creates both databases when it first creates the `postgres_data` volume ([docker/initdb/](docker/initdb/)). GoFlow and the integration tests create the tables themselves.

If your volume existed before this script was added, `goflow-test` won't exist yet. Create it once:

```powershell
docker compose exec -T postgres psql -U goflow -d goflow -c 'CREATE DATABASE "goflow-test";'
```

To delete all jobs but keep the tables:

```bash
docker compose exec -T postgres psql -U goflow -d goflow -c "TRUNCATE jobs;"
docker compose exec -T postgres psql -U goflow -d goflow-test -c "TRUNCATE jobs;"
```

To delete both databases and all their data, run `docker compose down -v`. The next `docker compose up -d postgres` creates them again, empty.

## PostgreSQL integration tests

The PostgreSQL integration tests read `GOFLOW_DSN` from `.env.test` (not `.env`). Keep this file local and point it at the `goflow-test` database. Never point it at the application's database or a production database: the tests create and delete jobs, and they recover every expired job in the database they use. The tests are skipped when `.env.test` is absent.

Create `.env.test` in the repository root:

```dotenv
GOFLOW_DSN=host=localhost port=5432 user=goflow password=goflow dbname=goflow-test sslmode=disable
```

`.env.test` is ignored by Git. Run the integration tests with:

```powershell
go test ./internal/store -run "TestPostgres" -count=1 -v
```

The tests cover concurrent migrations, idempotency keys and stale writes:

- `TestPostgresIdempotencyKey` submits one key from 20 goroutines at once, and checks that only one job is created and that it keeps its key through its lifecycle.
- `TestPostgresCreatesSeparateJobsWithoutIdempotencyKey` checks that two submissions without a key create two jobs.
- `TestPostgresRejectsStatusUpdateWithExpiredLeaseBeforeRecovery` lets a lease expire before recovery runs, and checks that PostgreSQL rejects the old holder's update.
- `TestPostgresRejectsStaleWriteFromEarlierAttemptWithSameLeaseOwner` has a second claim reuse the same lease owner. It checks that the earlier attempt can't finish the job, but the current attempt can.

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

## Limitations

- The API and the workers run in the same process. To scale out, run more GoFlow processes against the same PostgreSQL database.
- Docker Compose runs only PostgreSQL, not GoFlow itself.
- Migrations have no version tracking. Every file runs on every startup, so each one must be idempotent. Some statements, such as replacing `jobs_status_check`, briefly lock the `jobs` table while a process starts.
- Workers find new jobs by polling every 500 ms, so a job can wait up to 500 ms before it starts.
- The in-memory store checks the lease owner and expiry, but not the attempt number. Use PostgreSQL for anything that runs more than one process.

# CLAUDE.md

GoFlow is a small distributed job execution engine in Go (module `goflow`, Go 1.22). An HTTP API accepts and reports jobs. In-process workers claim jobs from a shared store (in-memory or PostgreSQL) using leases, run them, and record results with retry/backoff and dead-lettering. See [README.md](README.md) for user-facing docs.

## Commands

The dev machine is Windows: prefer PowerShell syntax in docs. `make` targets are thin wrappers.

| Task | Command |
|---|---|
| Run (in-memory unless `GOFLOW_DSN` set) | `go run ./cmd/goflow` (listens on `:8080`) |
| Unit tests | `go test ./...` |
| Race tests | `go test -race ./...` |
| Single test | `go test ./internal/store -run TestMemoryStoreClaimsPendingJobsOnceConcurrently -v` |
| Postgres integration tests | `go test ./internal/store -run "TestPostgres" -count=1 -v` |
| Format | `golangci-lint fmt` (`make fmt`) |
| Lint | `golangci-lint run` (`make lint`) |
| Lint + test | `make check` |
| Start Postgres | `docker compose up -d postgres` |

Lint config: [.golangci.yml](.golangci.yml) (golangci-lint v2). It runs gofmt with `simplify` and goimports with `local-prefixes: goflow`, so imports go in three groups: stdlib, third-party, then `goflow/...`. The pre-commit hook ([.githooks/pre-commit](.githooks/pre-commit), enabled with `make hooks`) formats staged Go files and runs the full linter.

## Layout

- [cmd/goflow/main.go](cmd/goflow/main.go): wiring. Loads `.env` (existing env vars win), picks the store, and starts `worker.RunPolling` and the HTTP server in one process. Shuts down gracefully on SIGINT/SIGTERM.
- [internal/job/](internal/job/): domain layer; imports no other internal package.
  - `model.go`: `Job`, `JobStatus`, and `NewJob` (validates type, UUIDv4 id, `MaxAttempts: 3`).
  - `transitions.go`: pure state transitions `AfterSuccess`, `AfterFailure`, and `AfterLeaseExpiry`, plus `retryDelay` (1s, 2s, 4s, 8s, then capped at 16s). All retry and dead-letter policy lives here.
  - `service.go`: the `JobStore` interface, `Service` (a thin wrapper around the store), and `Execute` with the job types `sleep` and `compute`.
- [internal/store/](internal/store/): `JobStore` implementations.
  - `memory.go`: `MemoryStore`, mutex-guarded map.
  - `postgres.go` and `postgres_queries.go`: `PostgresStore` using `database/sql` + `lib/pq`. All SQL lives in `postgres_queries.go`.
- [internal/worker/](internal/worker/)
  - `poller.go`: `RunPolling`, the production worker loop.
  - `pool.go`: a channel-based `Pool` that only its test uses; production code doesn't use it.
- [internal/api/handler.go](internal/api/handler.go): a hand-rolled router on `http.Handler` (no mux library). Routes are `GET /health`, `POST /jobs`, `GET /jobs[?status=]`, and `GET /jobs/{id}`. The optional `processor` argument runs a job synchronously on submit; only tests use it.
- [migrations/](migrations/): `*.sql` files embedded by `embed.go` (`migrations.FS`). `OpenPostgres` calls `migrate` ([internal/store/postgres_migrate.go](internal/store/postgres_migrate.go)), which applies every file in name order, in one transaction, under `pg_advisory_xact_lock`. There is no version table: every file runs on every startup, so each must stay idempotent (`IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`, drop-then-add for constraints).

## Job lifecycle and concurrency model

This is the core of the project; keep both stores consistent with it.

1. **Claim**: `ClaimPending(leaseOwner, 30s)` takes the oldest `pending` job whose `next_retry_at` is past. It sets `running`, sets the lease, and increments `attempt_count`. In Postgres this is one `UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED)`.
2. **Renew**: while the handler runs, a goroutine renews the lease every 10s.
3. **Complete**: `Service.MarkSucceeded` / `MarkFailed` apply the pure transition, then call `store.UpdateStatus(job, expectedLeaseOwner)`. The expected owner is the lease owner *before* the transition clears it.
4. **Recover**: every poll tick (500ms), `RecoverExpired` moves `running` jobs whose lease has passed through `AfterLeaseExpiry`. Postgres does this in one transaction with `FOR UPDATE SKIP LOCKED`.
5. A failure or expiry when `attempt_count >= max_attempts` goes to `dead_letter`. Otherwise the job goes back to `pending` with `next_retry_at` set. `StatusFailed` exists in the enum and schema, but the worker flow never sets it.

**Guarded writes (fencing).** `updateJobStatusQuery` only updates a row when one of these holds:
- it is `running`, has the same `lease_owner`, the **same `attempt_count`**, and an unexpired lease (recovery passes `$14 = true` to skip the expiry check);
- it is not running, and the caller passes an empty expected owner.

`attempt_count` works as the fencing token. A zero rows-affected result is an error ("lease is no longer owned by ..."). `MemoryStore.UpdateStatus` checks the owner and the expiry, but **not** `attempt_count`. Keep this in mind when you change the fencing logic.

**Worker IDs** are `<hostname>-<uuid>-<index>` (`newInstanceID` in `poller.go`). They used to be PID-based, which collided across containers.

## Conventions

- Store methods take and return `job.Job` by value. Transitions are pure functions on a value receiver that take `now` as a parameter, so tests can be deterministic.
- `Service` and `PostgresStore` methods guard against nil receivers and nil stores. Keep that pattern in new methods.
- Times are stored and compared in UTC. In Postgres, use `NOW()` for lease and claim times rather than Go time.
- When you add a column, update in step: the `Job` struct, a migration (a new numbered, idempotent file in `migrations/`), every SELECT/RETURNING column list in `postgres_queries.go`, `scanJob`'s destination order, and `createJobQuery` / `statusUpdateArgs` (positional `$n` params).
- When you add a job type, update both `NewJob` (validation) and `Execute` (dispatch).
- Lint excludes `errcheck` in `_test.go`, and revive's `exported`/`package-comments` rules are off.

## Environment and tests

- `GOFLOW_DSN`: Postgres DSN. If unset, GoFlow uses the in-memory store. See [.env.example](.env.example).
- `GOFLOW_WORKERS`: number of workers; default 4, and invalid values fall back to 4.
- `.env` and `.env.test` are gitignored. Postgres tests read `GOFLOW_DSN` from `.env.test` in the repo root, and **skip** if that file is absent. That DSN must point at the `goflow-test` database, never the app database, because the tests recover *every* expired job in it.
- `TestMemoryStorePersistsJobs` lives in `postgres_test.go`, not `memory_test.go`.

## Known discrepancies

- [compose.yaml](compose.yaml) mounts [docker/initdb/](docker/initdb/), which creates `goflow-test`, but Postgres only runs it when the `postgres_data` volume is new. Older volumes need `CREATE DATABASE "goflow-test"` once by hand. Tables come from GoFlow's startup migration in both databases.
- The [Dockerfile](Dockerfile) build image is `golang:1.27.3-alpine3.24`, while `go.mod` says `go 1.22`.
- The README's Architecture and Limitations sections describe the lifecycle and fencing. Update them when that behavior changes.

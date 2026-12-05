# GoFlow

GoFlow is a small distributed job execution engine built in Go. Workers poll the configured store for jobs, while the API accepts submissions and reports job state.

## Features

- Submit jobs through a small HTTP API
- Maintain job state in memory or in PostgreSQL
- Run configurable in-process workers that claim pending jobs from the shared store
- Support `sleep` and `compute` workloads
- Recover pending jobs on startup

## Quick start

```bash
go test ./...
```

To run with PostgreSQL locally, start the database and apply the migration:

```bash
docker compose up -d postgres
```

In PowerShell, create a local `.env` from the example:

```powershell
Copy-Item .env.example .env
Get-Content -Raw .\migrations\001_create_jobs.sql |
  docker compose exec -T postgres psql -U goflow -d goflow
```

Then start the API:

```powershell
go run ./cmd/goflow
```

The application loads `GOFLOW_DSN` from `.env` in the current directory. Existing process environment variables take precedence. The application listens on `:8080` by default. If `GOFLOW_DSN` is unset, it uses in-memory storage.

Workers claim pending jobs from the store every 500 ms. PostgreSQL claims are atomic, so concurrent workers skip rows already claimed by another worker. Each claim has a 30-second lease, renewed every 10 seconds. Expired leases are recovered on the polling cycle; jobs are retried with exponential backoff and moved to `dead_letter` after three attempts. API and workers still run in the same process.

## PostgreSQL integration test

The PostgreSQL lease-expiration integration test reads `GOFLOW_TEST_DATABASE_URL` from `.env.test`. Keep this file local and use a dedicated test database and login; do not point it at the application's or production database. The test is skipped when `.env.test` is absent.

Start the local PostgreSQL container and create a test-only role and database. Replace the sample password with a test-only value:

```powershell
docker compose up -d postgres
docker compose exec -T postgres psql -U goflow -d goflow -c "CREATE ROLE goflow_test LOGIN PASSWORD 'replace-with-test-only-password';"
docker compose exec -T postgres psql -U goflow -d goflow -c "CREATE DATABASE goflow_test OWNER goflow_test;"
```

Apply the schema migration to the test database:

```powershell
docker compose cp .\migrations\001_create_jobs.sql postgres:/tmp/001_create_jobs.sql
docker compose exec -T postgres psql -U goflow_test -d goflow_test -f /tmp/001_create_jobs.sql
```

Create `.env.test` in the repository root with the matching test DSN:

```dotenv
GOFLOW_TEST_DATABASE_URL=postgres://goflow_test:replace-with-test-only-password@localhost:5432/goflow_test?sslmode=disable
```

`.env.test` is ignored by Git. Run the integration test with:

```powershell
go test ./internal/store -run "TestPostgresRejectsStatusUpdateWithExpiredLeaseBeforeRecovery" -count=1 -v
```

The test inserts a job, expires its lease before recovery, and verifies PostgreSQL rejects the stale completion update.

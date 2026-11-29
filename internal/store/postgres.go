package store

import (
    "context"
    "database/sql"
    "encoding/json"
    "fmt"
    "strings"
    "time"

    _ "github.com/lib/pq"
    "goflow/internal/job"
)

// PostgresStore persists jobs in PostgreSQL.
type PostgresStore struct {
    db *sql.DB
}

func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
    if strings.TrimSpace(dsn) == "" {
        return nil, fmt.Errorf("postgres DSN is required")
    }
    db, err := sql.Open("postgres", dsn)
    if err != nil {
        return nil, err
    }
    if err := db.PingContext(ctx); err != nil {
        _ = db.Close()
        return nil, err
    }
    return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Create(ctx context.Context, j job.Job) (job.Job, error) {
    if s == nil || s.db == nil {
        return j, nil
    }
    query := `INSERT INTO jobs (
        id, type, payload, status, result, error_message, created_at, started_at, completed_at,
        lease_owner, lease_until, attempt_count, max_attempts, last_error, next_retry_at
    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`
    _, err := s.db.ExecContext(ctx, query,
        j.ID, j.Type, payloadToJSON(j.Payload), j.Status, resultToJSON(j.Result), j.ErrorMessage, j.CreatedAt.UTC(), nilTime(j.StartedAt), nilTime(j.CompletedAt),
        j.LeaseOwner, nilTime(j.LeaseUntil), j.AttemptCount, j.MaxAttempts, j.LastError, nilTime(j.NextRetryAt),
    )
    if err != nil {
        return job.Job{}, err
    }
    return j, nil
}

func (s *PostgresStore) GetByID(ctx context.Context, id string) (job.Job, error) {
    if s == nil || s.db == nil {
        return job.Job{}, fmt.Errorf("job %s not found", id)
    }
    query := `SELECT id, type, payload, status, result, error_message, created_at, started_at, completed_at,
        lease_owner, lease_until, attempt_count, max_attempts, last_error, next_retry_at
        FROM jobs WHERE id = $1`
    row := s.db.QueryRowContext(ctx, query, id)
    var j job.Job
    var payload []byte
    var result []byte
    var createdAt, startedAt, completedAt, leaseUntil, nextRetryAt sql.NullTime
    if err := row.Scan(
    	&j.ID, &j.Type, &payload, &j.Status, &result, &j.ErrorMessage,
    	&createdAt, &startedAt, &completedAt, &j.LeaseOwner, &leaseUntil,
    	&j.AttemptCount, &j.MaxAttempts, &j.LastError, &nextRetryAt,
    ); err != nil {
        return job.Job{}, err
    }
    j.Payload = parsePayload(payload)
    j.Result = parseResult(result)
    if createdAt.Valid {
        j.CreatedAt = createdAt.Time
    }
    if startedAt.Valid {
        ts := startedAt.Time
        j.StartedAt = &ts
    }
    if completedAt.Valid {
        ts := completedAt.Time
        j.CompletedAt = &ts
    }
    if leaseUntil.Valid {
        ts := leaseUntil.Time
        j.LeaseUntil = &ts
    }
    if nextRetryAt.Valid {
        ts := nextRetryAt.Time
        j.NextRetryAt = &ts
    }
    return j, nil
}

func (s *PostgresStore) List(ctx context.Context, status ...job.JobStatus) ([]job.Job, error) {
    if s == nil || s.db == nil {
        return nil, nil
    }
    query := `SELECT id, type, payload, status, result, error_message, created_at, started_at, completed_at,
        lease_owner, lease_until, attempt_count, max_attempts, last_error, next_retry_at
        FROM jobs`
    if len(status) > 0 && status[0] != "" {
        query += ` WHERE status = $1`
    }
    query += ` ORDER BY created_at DESC`

    var rows *sql.Rows
    var err error
    if len(status) > 0 && status[0] != "" {
        rows, err = s.db.QueryContext(ctx, query, string(status[0]))
    } else {
        rows, err = s.db.QueryContext(ctx, query)
    }
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var jobs []job.Job
    for rows.Next() {
        var j job.Job
        var payload, result []byte
        var createdAt, startedAt, completedAt, leaseUntil, nextRetryAt sql.NullTime
        if err := rows.Scan(
            &j.ID, &j.Type, &payload, &j.Status, &result, &j.ErrorMessage,
            &createdAt, &startedAt, &completedAt, &j.LeaseOwner, &leaseUntil,
            &j.AttemptCount, &j.MaxAttempts, &j.LastError, &nextRetryAt,
        ); err != nil {
            return nil, err
        }
        j.Payload = parsePayload(payload)
        j.Result = parseResult(result)
        if createdAt.Valid {
            j.CreatedAt = createdAt.Time
        }
        if startedAt.Valid {
            ts := startedAt.Time
            j.StartedAt = &ts
        }
        if completedAt.Valid {
            ts := completedAt.Time
            j.CompletedAt = &ts
        }
        if leaseUntil.Valid {
            ts := leaseUntil.Time
            j.LeaseUntil = &ts
        }
        if nextRetryAt.Valid {
            ts := nextRetryAt.Time
            j.NextRetryAt = &ts
        }
        jobs = append(jobs, j)
    }
    return jobs, rows.Err()
}

func (s *PostgresStore) UpdateStatus(ctx context.Context, j job.Job) (job.Job, error) {
    if s == nil || s.db == nil {
        return j, nil
    }
    leaseOwner := j.LeaseOwner
    query := `UPDATE jobs
        SET status = $1, result = $2, error_message = $3, started_at = $4,
            completed_at = $5, attempt_count = $6, max_attempts = $7,
            last_error = $8, next_retry_at = $9,
            lease_owner = CASE WHEN $1 = 'running' THEN lease_owner ELSE '' END,
            lease_until = CASE WHEN $1 = 'running' THEN lease_until ELSE NULL END
        WHERE id = $10
          AND (status != 'running' OR lease_owner = $11 OR lease_owner = '')`
    result, err := s.db.ExecContext(ctx, query,
        j.Status,
        resultToJSON(j.Result),
        j.ErrorMessage,
        nilTime(j.StartedAt),
        nilTime(j.CompletedAt),
        j.AttemptCount,
        j.MaxAttempts,
        j.LastError,
        nilTime(j.NextRetryAt),
        j.ID,
        leaseOwner,
    )
    if err != nil {
        return job.Job{}, err
    }
    affected, err := result.RowsAffected()
    if err != nil {
        return job.Job{}, err
    }
    if affected == 0 {
        return job.Job{}, fmt.Errorf("job %s lease is no longer owned by %s", j.ID, leaseOwner)
    }
    j.LeaseOwner = ""
    j.LeaseUntil = nil
    return j, nil
}

func (s *PostgresStore) ClaimPending(ctx context.Context, leaseOwner string, leaseDuration time.Duration) (job.Job, bool, error) {
    if s == nil || s.db == nil {
        return job.Job{}, false, fmt.Errorf("postgres store is unavailable")
    }
    if leaseOwner == "" {
        return job.Job{}, false, fmt.Errorf("lease owner is required")
    }
    if leaseDuration <= 0 {
        leaseDuration = 30 * time.Second
    }

    query := `WITH candidate AS (
    SELECT id
    FROM jobs
    WHERE status = 'pending'
      AND (next_retry_at IS NULL OR next_retry_at <= NOW())
    ORDER BY created_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET status = 'running', started_at = NOW(),
    lease_owner = $1, lease_until = NOW() + $2::interval,
    attempt_count = attempt_count + 1, next_retry_at = NULL
FROM candidate
WHERE j.id = candidate.id
RETURNING j.id, j.type, j.payload, j.status, j.result, j.error_message,
    j.created_at, j.started_at, j.completed_at, j.lease_owner, j.lease_until,
    j.attempt_count, j.max_attempts, j.last_error, j.next_retry_at`

    var j job.Job
    var payload, result []byte
    var createdAt, startedAt, completedAt, leaseUntil, nextRetryAt sql.NullTime
    err := s.db.QueryRowContext(ctx, query, leaseOwner, leaseDuration.String()).Scan(
        &j.ID, &j.Type, &payload, &j.Status, &result, &j.ErrorMessage,
        &createdAt, &startedAt, &completedAt,
        &j.LeaseOwner, &leaseUntil, &j.AttemptCount, &j.MaxAttempts,
        &j.LastError, &nextRetryAt,
    )
    if err == sql.ErrNoRows {
        return job.Job{}, false, nil
    }
    if err != nil {
        return job.Job{}, false, err
    }

    j.Payload = parsePayload(payload)
    j.Result = parseResult(result)
    if createdAt.Valid {
        j.CreatedAt = createdAt.Time
    }
    if startedAt.Valid {
        ts := startedAt.Time
        j.StartedAt = &ts
    }
    if completedAt.Valid {
        ts := completedAt.Time
        j.CompletedAt = &ts
    }
    if leaseUntil.Valid {
        ts := leaseUntil.Time
        j.LeaseUntil = &ts
    }
    if nextRetryAt.Valid {
        ts := nextRetryAt.Time
        j.NextRetryAt = &ts
    }
    return j, true, nil
}

func (s *PostgresStore) RenewLease(ctx context.Context, j job.Job, leaseDuration time.Duration) (job.Job, error) {
    if s == nil || s.db == nil {
        return job.Job{}, fmt.Errorf("postgres store is unavailable")
    }
    if leaseDuration <= 0 {
        leaseDuration = 30 * time.Second
    }
    query := `UPDATE jobs
        SET lease_until = NOW() + $1::interval
        WHERE id = $2 AND status = 'running' AND lease_owner = $3
        RETURNING lease_until`
    var leaseUntil sql.NullTime
    err := s.db.QueryRowContext(ctx, query, leaseDuration.String(), j.ID, j.LeaseOwner).Scan(&leaseUntil)
    if err == sql.ErrNoRows {
        return job.Job{}, fmt.Errorf("job %s lease is no longer owned by %s", j.ID, j.LeaseOwner)
    }
    if err != nil {
        return job.Job{}, err
    }
    if leaseUntil.Valid {
        ts := leaseUntil.Time
        j.LeaseUntil = &ts
    }
    return j, nil
}

func (s *PostgresStore) RecoverExpired(ctx context.Context) ([]job.Job, error) {
    if s == nil || s.db == nil {
        return nil, nil
    }
    rows, err := s.db.QueryContext(ctx, `
        UPDATE jobs
        SET status = 'pending', started_at = NULL, lease_owner = '',
            lease_until = NULL, next_retry_at = NOW(),
            last_error = 'lease expired', error_message = 'lease expired'
        WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= NOW()
        RETURNING id, type, payload, status, result, error_message,
            created_at, started_at, completed_at, lease_owner, lease_until,
            attempt_count, max_attempts, last_error, next_retry_at`)
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var all []job.Job
    for rows.Next() {
        var j job.Job
        var payload, result []byte
        var createdAt, startedAt, completedAt, leaseUntil, nextRetryAt sql.NullTime
        if err := rows.Scan(
            &j.ID, &j.Type, &payload, &j.Status, &result, &j.ErrorMessage,
            &createdAt, &startedAt, &completedAt, &j.LeaseOwner, &leaseUntil,
            &j.AttemptCount, &j.MaxAttempts, &j.LastError, &nextRetryAt,
        ); err != nil {
            return nil, err
        }
        j.Payload = parsePayload(payload)
        j.Result = parseResult(result)
        if createdAt.Valid {
            j.CreatedAt = createdAt.Time
        }
        if startedAt.Valid {
            ts := startedAt.Time
            j.StartedAt = &ts
        }
        if completedAt.Valid {
            ts := completedAt.Time
            j.CompletedAt = &ts
        }
        if leaseUntil.Valid {
            ts := leaseUntil.Time
            j.LeaseUntil = &ts
        }
        if nextRetryAt.Valid {
            ts := nextRetryAt.Time
            j.NextRetryAt = &ts
        }
        all = append(all, j)
    }
    return all, rows.Err()
}

func (s *PostgresStore) Close() error {
    if s == nil || s.db == nil {
        return nil
    }
    return s.db.Close()
}

func payloadToJSON(v any) []byte {
    if v == nil {
        return []byte("{}")
    }
    b, _ := MarshalJSON(v)
    return b
}

func resultToJSON(v any) any {
    if v == nil {
        return nil
    }
    b, _ := MarshalJSON(v)
    return b
}

func parsePayload(raw []byte) map[string]any {
    if len(raw) == 0 {
        return map[string]any{}
    }
    var out map[string]any
    if err := json.Unmarshal(raw, &out); err != nil {
        return map[string]any{}
    }
    if out == nil {
        return map[string]any{}
    }
    return out
}

func parseResult(raw []byte) any {
    if len(raw) == 0 {
        return nil
    }
    var out any
    if err := json.Unmarshal(raw, &out); err != nil {
        return nil
    }
    return out
}

func nilTime(t *time.Time) any {
    if t == nil {
        return nil
    }
    return t.UTC()
}

func MarshalJSON(v any) ([]byte, error) {
    return json.Marshal(v)
}

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"goflow/internal/job"

	_ "github.com/lib/pq"
)

// maxOpenConns caps the pool shared by the API and the workers. Without a cap, a
// burst of requests uses up the server's connections (100 by default), and
// workers can no longer save results before their leases expire.
const maxOpenConns = 25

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
	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxOpenConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Create(ctx context.Context, j job.Job) (job.Job, error) {
	if s == nil || s.db == nil {
		return j, nil
	}
	result, err := s.db.ExecContext(ctx, createJobQuery,
		j.ID, j.Type, payloadToJSON(j.Payload), j.Status, resultToJSON(j.Result), j.ErrorMessage, j.CreatedAt.UTC(), nilTime(j.StartedAt), nilTime(j.CompletedAt),
		j.LeaseOwner, nilTime(j.LeaseUntil), j.AttemptCount, j.MaxAttempts, j.LastError, nilTime(j.NextRetryAt),
		sql.NullString{String: j.IdempotencyKey, Valid: j.IdempotencyKey != ""},
	)
	if err != nil {
		return job.Job{}, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return job.Job{}, err
	}
	if affected == 0 {
		return scanJob(s.db.QueryRowContext(ctx, getJobByKeyQuery, j.IdempotencyKey))
	}
	return j, nil
}

func (s *PostgresStore) GetByID(ctx context.Context, id string) (job.Job, error) {
	if s == nil || s.db == nil {
		return job.Job{}, fmt.Errorf("job %s not found", id)
	}
	row := s.db.QueryRowContext(ctx, getJobByIDQuery, id)
	return scanJob(row)
}

func (s *PostgresStore) List(ctx context.Context, status ...job.JobStatus) ([]job.Job, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	if len(status) > 0 && status[0] != "" {
		rows, err := s.db.QueryContext(ctx, listJobsByStatusQuery, string(status[0]))
		if err != nil {
			return nil, err
		}
		return scanJobs(rows)
	}
	rows, err := s.db.QueryContext(ctx, listJobsQuery)
	if err != nil {
		return nil, err
	}
	return scanJobs(rows)
}

func scanJobs(rows *sql.Rows) ([]job.Job, error) {
	defer rows.Close()

	var jobs []job.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(row rowScanner, extra ...any) (job.Job, error) {
	var j job.Job
	var payload, result []byte
	var idempotencyKey sql.NullString
	var createdAt, startedAt, completedAt, leaseUntil, nextRetryAt sql.NullTime
	dest := []any{
		&j.ID, &j.Type, &payload, &j.Status, &result, &j.ErrorMessage,
		&createdAt, &startedAt, &completedAt, &j.LeaseOwner, &leaseUntil,
		&j.AttemptCount, &j.MaxAttempts, &j.LastError, &nextRetryAt,
		&idempotencyKey,
	}
	dest = append(dest, extra...)
	if err := row.Scan(dest...); err != nil {
		return job.Job{}, err
	}
	j.IdempotencyKey = idempotencyKey.String
	j.Payload = parsePayload(payload)
	j.Result = parseResult(result)
	if createdAt.Valid {
		j.CreatedAt = createdAt.Time
	}
	j.StartedAt = nullableTimePointer(startedAt)
	j.CompletedAt = nullableTimePointer(completedAt)
	j.LeaseUntil = nullableTimePointer(leaseUntil)
	j.NextRetryAt = nullableTimePointer(nextRetryAt)
	return j, nil
}

func (s *PostgresStore) UpdateStatus(ctx context.Context, j job.Job, expectedLeaseOwner string) (job.Job, error) {
	if s == nil || s.db == nil {
		return j, nil
	}
	result, err := s.db.ExecContext(ctx, updateJobStatusQuery, statusUpdateArgs(j, expectedLeaseOwner, false)...)
	if err != nil {
		return job.Job{}, err
	}
	if err := requireStatusUpdate(result, j, expectedLeaseOwner); err != nil {
		return job.Job{}, err
	}
	return j, nil
}

func statusUpdateArgs(j job.Job, leaseOwner string, allowExpiredLease bool) []any {
	return []any{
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
		j.LeaseOwner,
		nilTime(j.LeaseUntil),
		allowExpiredLease,
	}
}

func requireStatusUpdate(result sql.Result, j job.Job, leaseOwner string) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return fmt.Errorf("job %s lease is no longer owned by %s", j.ID, leaseOwner)
	}
	return nil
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

	j, err := scanJob(s.db.QueryRowContext(ctx, claimPendingJobQuery, leaseOwner, leaseDuration.String()))
	if errors.Is(err, sql.ErrNoRows) {
		return job.Job{}, false, nil
	}
	if err != nil {
		return job.Job{}, false, err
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
	var leaseUntil sql.NullTime
	err := s.db.QueryRowContext(ctx, renewJobLeaseQuery, leaseDuration.String(), j.ID, j.LeaseOwner).Scan(&leaseUntil)
	if errors.Is(err, sql.ErrNoRows) {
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit

	expired, err := selectExpired(ctx, tx)
	if err != nil {
		return nil, err
	}

	recovered := make([]job.Job, 0, len(expired))
	for _, item := range expired {
		result, err := tx.ExecContext(ctx, updateJobStatusQuery, statusUpdateArgs(item.job, item.leaseOwner, true)...)
		if err != nil {
			return nil, err
		}
		if err := requireStatusUpdate(result, item.job, item.leaseOwner); err != nil {
			return nil, err
		}
		recovered = append(recovered, item.job)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return recovered, nil
}

type expiredJob struct {
	job        job.Job
	leaseOwner string
}

// selectExpired locks running jobs whose lease has passed and returns each
// one in its recovered state, paired with the owner whose lease expired.
func selectExpired(ctx context.Context, tx *sql.Tx) ([]expiredJob, error) {
	rows, err := tx.QueryContext(ctx, recoverExpiredJobsQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var expired []expiredJob
	for rows.Next() {
		var now time.Time
		j, err := scanJob(rows, &now)
		if err != nil {
			return nil, err
		}
		expired = append(expired, expiredJob{
			job:        j.AfterLeaseExpiry(now.UTC()),
			leaseOwner: j.LeaseOwner,
		})
	}
	return expired, rows.Err()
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

func nullableTimePointer(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	value := t.Time
	return &value
}

func MarshalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

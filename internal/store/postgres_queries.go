package store

const createJobQuery = `
    INSERT INTO jobs (
        id, type, payload, status, result, error_message, created_at, started_at, completed_at,
        lease_owner, lease_until, attempt_count, max_attempts, last_error, next_retry_at,
        idempotency_key
    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
    ON CONFLICT (idempotency_key) DO NOTHING`

const getJobByIDQuery = `
    SELECT id, type, payload, status, result, error_message,
        created_at, started_at, completed_at, lease_owner, lease_until,
        attempt_count, max_attempts, last_error, next_retry_at, idempotency_key
    FROM jobs WHERE id = $1`

const getJobByKeyQuery = `
    SELECT id, type, payload, status, result, error_message,
        created_at, started_at, completed_at, lease_owner, lease_until,
        attempt_count, max_attempts, last_error, next_retry_at, idempotency_key
    FROM jobs WHERE idempotency_key = $1`

const listJobsQuery = `
    SELECT id, type, payload, status, result, error_message,
        created_at, started_at, completed_at, lease_owner, lease_until,
        attempt_count, max_attempts, last_error, next_retry_at, idempotency_key
    FROM jobs
    ORDER BY created_at DESC`

const listJobsByStatusQuery = `
    SELECT id, type, payload, status, result, error_message,
        created_at, started_at, completed_at, lease_owner, lease_until,
        attempt_count, max_attempts, last_error, next_retry_at, idempotency_key
    FROM jobs
    WHERE status = $1
    ORDER BY created_at DESC`

const updateJobStatusQuery = `
    UPDATE jobs
    SET status = $1, result = $2, error_message = $3, started_at = $4,
        completed_at = $5, attempt_count = $6, max_attempts = $7,
        last_error = $8, next_retry_at = $9,
        lease_owner = $12,
        lease_until = $13
    WHERE id = $10
        AND (
            (status = 'running' AND lease_owner = $11 AND attempt_count = $6
                AND ($14 OR lease_until > NOW()))
            OR (status != 'running' AND $11 = '')
        )`

const claimPendingJobQuery = `
    WITH candidate AS (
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
        j.attempt_count, j.max_attempts, j.last_error, j.next_retry_at, j.idempotency_key`

const renewJobLeaseQuery = `
    UPDATE jobs
    SET lease_until = NOW() + $1::interval
    WHERE id = $2 AND status = 'running' AND lease_owner = $3
    RETURNING lease_until`

const recoverExpiredJobsQuery = `
    SELECT id, type, payload, status, result, error_message,
        created_at, started_at, completed_at, lease_owner, lease_until,
        attempt_count, max_attempts, last_error, next_retry_at, idempotency_key, NOW()
    FROM jobs
    WHERE status = 'running'
        AND lease_until IS NOT NULL
        AND lease_until <= NOW()
    ORDER BY lease_until
    FOR UPDATE SKIP LOCKED`

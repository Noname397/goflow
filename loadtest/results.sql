-- Results of one load-test run. TRUNCATE jobs before each run, or these
-- numbers mix runs together. Run it after the workers have finished:
--
--   Get-Content -Raw .\loadtest\results.sql |
--     docker compose exec -T postgres psql -U goflow -d goflow-load
--
-- Timestamps: created_at is set on submit, started_at when a worker claims the
-- job (again on each retry), completed_at when the result is saved.

\echo
\echo '=== 1. Is the run finished? (pending and running should be 0)'
SELECT status, count(*) AS jobs
FROM jobs GROUP BY status ORDER BY status;


\echo
\echo '=== 2. How fast workers finish jobs'

\echo '--- overall: first claim to last completion'
SELECT count(*) AS succeeded,
       round(EXTRACT(EPOCH FROM max(completed_at) - min(started_at))::numeric, 2) AS seconds,
       round((count(*) / NULLIF(EXTRACT(EPOCH FROM max(completed_at) - min(started_at)), 0))::numeric, 1) AS jobs_per_sec
FROM jobs WHERE status = 'succeeded';

\echo '--- sustained worker throughput: only seconds when a backlog was waiting,'
\echo '    so workers were never idle (the number to compare across worker counts)'
WITH per_second AS (
    SELECT date_trunc('second', completed_at) AS second, count(*) AS done
    FROM jobs WHERE status = 'succeeded'
    GROUP BY 1
), busy AS (
    SELECT p.second, p.done
    FROM per_second p
    WHERE EXISTS (            -- some job was already submitted and still not started
        SELECT 1 FROM jobs j
        WHERE j.created_at <= p.second
          AND j.started_at >= p.second + INTERVAL '1 second'
    )
)
SELECT count(*) AS busy_seconds,
       round(avg(done), 1) AS avg_jobs_per_sec,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY done) AS median_jobs_per_sec,
       max(done) AS peak_jobs_per_sec
FROM busy;

\echo '--- completions per second (look for a flat line while the backlog drains)'
SELECT to_char(date_trunc('second', completed_at), 'HH24:MI:SS') AS second,
       count(*) AS done
FROM jobs WHERE status = 'succeeded'
GROUP BY date_trunc('second', completed_at)
ORDER BY date_trunc('second', completed_at);

\echo '--- time a worker spends on one job, started_at to completed_at (ms)'
SELECT round(percentile_cont(0.50) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p95,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p99,
       round(max(ms)::numeric, 2) AS max
FROM (SELECT EXTRACT(EPOCH FROM completed_at - started_at) * 1000 AS ms
      FROM jobs WHERE status = 'succeeded') t;


\echo
\echo '=== 3. End-to-end latency, submit to done, split into waiting and running (seconds)'
SELECT part,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY s)::numeric, 3) AS p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY s)::numeric, 3) AS p95,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY s)::numeric, 3) AS p99,
       round(max(s)::numeric, 3) AS max
FROM (
    SELECT 'end_to_end' AS part, 1 AS ord, EXTRACT(EPOCH FROM completed_at - created_at) AS s
    FROM jobs WHERE status = 'succeeded'
    UNION ALL
    SELECT 'waiting (created -> started)', 2, EXTRACT(EPOCH FROM started_at - created_at)
    FROM jobs WHERE status = 'succeeded'
    UNION ALL
    SELECT 'running (started -> done)', 3, EXTRACT(EPOCH FROM completed_at - started_at)
    FROM jobs WHERE status = 'succeeded'
) t
GROUP BY part, ord ORDER BY ord;


\echo
\echo '=== 4. Did any job run more than once? (0 unless a process was killed)'
\echo '    attempt_count goes up by one on every claim, so attempt_count > 1'
\echo '    means a worker started the job again after an earlier try.'
SELECT attempt_count, status, count(*) AS jobs
FROM jobs
GROUP BY attempt_count, status
ORDER BY attempt_count, status;

\echo '--- jobs that ran more than once, with the last error (first 20)'
SELECT id, status, attempt_count, max_attempts,
       left(coalesce(nullif(last_error, ''), error_message, ''), 80) AS last_error
FROM jobs
WHERE attempt_count > 1
ORDER BY created_at
LIMIT 20;

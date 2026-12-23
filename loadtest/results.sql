-- Run after every phase:
--   docker compose exec -T postgres psql -U goflow -d goflow-load < loadtest/results.sql

\echo '--- jobs by status (pending, running and dead_letter should end at 0)'
SELECT status, count(*) FROM jobs GROUP BY status ORDER BY status;

\echo '--- jobs that took more than one attempt (0 unless a process was killed)'
SELECT count(*) AS retried FROM jobs WHERE attempt_count > 1;

\echo '--- drain throughput: first start to last completion'
SELECT count(*) AS succeeded,
       round(EXTRACT(EPOCH FROM max(completed_at) - min(started_at))::numeric, 2) AS seconds,
       round((count(*) / NULLIF(EXTRACT(EPOCH FROM max(completed_at) - min(started_at)), 0))::numeric, 1) AS jobs_per_sec
FROM jobs WHERE status = 'succeeded';

\echo '--- end-to-end latency, created_at to completed_at (seconds)'
SELECT round(percentile_cont(0.50) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - created_at))::numeric, 3) AS p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - created_at))::numeric, 3) AS p95,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - created_at))::numeric, 3) AS p99,
       round(max(EXTRACT(EPOCH FROM completed_at - created_at))::numeric, 3) AS max
FROM jobs WHERE status = 'succeeded';

\echo '--- run time per job, started_at to completed_at (seconds)'
SELECT round(percentile_cont(0.50) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - started_at))::numeric, 4) AS p50,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - started_at))::numeric, 4) AS p99
FROM jobs WHERE status = 'succeeded';

-- Phase 2: insert a backlog of pending sleep jobs straight into the database.
-- Stop GoFlow first, run this, then start GoFlow and time the drain.
--
--   docker compose exec -T postgres psql -U goflow -d goflow-load -v n=20000 -v ms=0 < loadtest/seed.sql
--
-- created_at is spread by one microsecond per row so claim order is stable.
INSERT INTO jobs (id, type, payload, status, created_at, max_attempts)
SELECT gen_random_uuid(),
       'sleep',
       jsonb_build_object('duration_ms', :ms),
       'pending',
       NOW() + g * INTERVAL '1 microsecond',
       3
FROM generate_series(1, :n) AS g;

SELECT count(*) AS pending FROM jobs WHERE status = 'pending';

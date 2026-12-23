-- Runs once, when the postgres_data volume is first created.
-- GoFlow creates the tables itself at startup; this only adds the extra databases:
-- goflow-test for the integration tests, goflow-load for loadtest/run.sh.
CREATE DATABASE "goflow-test";
CREATE DATABASE "goflow-load";

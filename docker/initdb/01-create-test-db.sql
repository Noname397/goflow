-- Runs once, when the postgres_data volume is first created.
-- GoFlow creates the tables itself at startup; this only adds the test database.
CREATE DATABASE "goflow-test";

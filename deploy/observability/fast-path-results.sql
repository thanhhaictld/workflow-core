CREATE SCHEMA IF NOT EXISTS fast_path_bench;
CREATE TABLE IF NOT EXISTS fast_path_bench.arm_result(
  run_id text NOT NULL, scenario text NOT NULL, arm integer NOT NULL, mode text NOT NULL,
  workflow_count integer NOT NULL, concurrency integer NOT NULL, started_at timestamptz NOT NULL,
  finished_at timestamptz NOT NULL DEFAULT clock_timestamp(), result jsonb NOT NULL,
  PRIMARY KEY(run_id,arm));

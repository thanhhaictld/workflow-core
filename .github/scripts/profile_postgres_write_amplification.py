#!/usr/bin/env python3
"""Read-only PostgreSQL 17 statement/WAL attribution for an isolated stress cohort.

Run from repository root, with the same Compose project environment as the load.
No SQL text, payloads, credentials, or stats resets are exported.
"""
import argparse
import json
from pathlib import Path
import subprocess

SQL = """
SELECT json_build_object(
 'database', current_database(),
 'serverStarted', pg_postmaster_start_time(),
 'statementInfo', (SELECT row_to_json(i) FROM pg_stat_statements_info i),
 'wal', (SELECT json_build_object('bytes', wal_bytes::text,
     'records', wal_records, 'fpi', wal_fpi, 'reset', stats_reset) FROM pg_stat_wal),
 'db', (SELECT json_build_object('reset', stats_reset,
     'commits', xact_commit, 'rollbacks', xact_rollback,
     'inserted', tup_inserted, 'updated', tup_updated, 'deleted', tup_deleted)
     FROM pg_stat_database WHERE datname=current_database()),
 'statements', (SELECT coalesce(json_agg(row_to_json(s)), '[]'::json) FROM (
   SELECT userid::text AS userid, queryid::text AS fingerprint,
          CASE
            -- Attribute the whole top-level statement, including any mixed CTE.
            -- Check write shapes before broad table references.
            WHEN query ~* 'UPDATE[[:space:]]+wfc_scale[.]hub_task([[:space:]]|$)'
              AND query ~* 'epoch[[:space:]]*=[^,]*[+]'
              AND query ILIKE '%o.partition%' AND query ILIKE '%lease_until%' THEN 'merged_task_admission'
            WHEN query ~* 'UPDATE[[:space:]]+wfc_scale[.]hub_task([[:space:]]|$)'
              AND query ~* 'SET[[:space:]]+state[[:space:]]*=[[:space:]]*([$][0-9]+|[0-9]+)'
              AND query ILIKE '%result_json%' THEN 'task_completion'
            WHEN query ~* 'UPDATE[[:space:]]+wfc_scale[.]hub_task([[:space:]]|$)'
              AND query ~* 'epoch[[:space:]]*=[^,]*[+]'
              AND query ILIKE '%lease_until%' THEN 'task_admission'
            WHEN query ~* 'UPDATE[[:space:]]+wfc_scale[.]hub_task([[:space:]]|$)'
              AND query ~* 'SET[[:space:]]+lease_until[[:space:]]*=' THEN 'task_heartbeat'
            WHEN query ~* 'INSERT[[:space:]]+INTO[[:space:]]+wfc_scale[.]hub_task([[:space:](]|$)'
              THEN 'task_insertion'
            WHEN query ~* 'UPDATE[[:space:]]+wfc_scale[.]hub_task([[:space:]]|$)'
              THEN 'task_other_update'
            WHEN query ILIKE '%hub_matching_partition%' OR query ILIKE '%hub_matching_lease%' THEN 'matching_owner'
            WHEN query ILIKE '%hub_task_attempt%' THEN 'task_attempt'
            WHEN query ILIKE '%hub_task%' THEN 'task_queue'
            WHEN query ~* 'DELETE[[:space:]]+FROM[[:space:]]+wfc_scale[.]hub_native_subscription([[:space:]]|$)'
              THEN 'subscription_delete'
            WHEN query ~* 'INSERT[[:space:]]+INTO[[:space:]]+wfc_scale[.]hub_native_inbox([[:space:](]|$)'
              AND query ~* 'FROM[[:space:]]+wfc_scale[.]hub_native_subscription([[:space:]]|$)'
              THEN 'subscription_match'
            WHEN query ILIKE '%hub_native_inbox%' THEN 'native_inbox'
            WHEN query ILIKE '%hub_native_subscription%' THEN 'native_subscription'
            WHEN query ILIKE '%hub_workflow_event%' THEN 'history'
            WHEN query ILIKE '%hub_timer%' THEN 'timer'
            WHEN query ILIKE '%hub_workflow%' THEN 'workflow_state'
            ELSE 'other'
          END AS family,
          calls, rows, wal_bytes::text AS wal_bytes,
          wal_records, wal_fpi, shared_blks_dirtied, shared_blks_written,
          total_exec_time
   FROM pg_stat_statements
   WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
     AND toplevel AND queryid IS NOT NULL
     AND query NOT ILIKE '%pg_stat_statements%'
 ) s)
)::text
"""
COUNTERS = ("calls", "rows", "wal_bytes", "wal_records", "wal_fpi",
            "shared_blks_dirtied", "shared_blks_written", "total_exec_time")


def snapshot():
    result = subprocess.run([
        "docker", "compose", "-f", "scaling/observability/compose.yaml",
        "-f", "scaling/observability/compose.matching-ha.yaml",
        "-f", "scaling/observability/compose.matching-shards.yaml",
        "--env-file", "scaling/observability/.env.example",
        "exec", "-T", "postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "workflow", "-d", "workflow", "-Atc", SQL,
    ], check=True, capture_output=True, text=True, timeout=30)
    return json.loads(result.stdout)


def key(row):
    return row["userid"], row["fingerprint"]


def delta(before, after, fields):
    result = {}
    for field in fields:
        parse = float if field == "total_exec_time" else int
        value = parse(after[field]) - parse(before.get(field, 0))
        if value < 0:
            raise ValueError(f"Counter regressed: {field}")
        result[field] = value
    return result


def compare(before, after, completed):
    if completed <= 0:
        raise ValueError("A verified positive completion count is required")
    for field in ("database", "serverStarted"):
        if before[field] != after[field]:
            raise ValueError(f"Database identity changed: {field}")
    for section in ("db", "wal"):
        if before[section]["reset"] != after[section]["reset"]:
            raise ValueError(f"{section} statistics reset during cohort")
    for field in ("stats_reset", "dealloc"):
        if before["statementInfo"][field] != after["statementInfo"][field]:
            raise ValueError(f"Statement statistics changed: {field}")
    old = {key(row): row for row in before["statements"]}
    new = {key(row): row for row in after["statements"]}
    if old.keys() - new.keys():
        raise ValueError("Statement fingerprints disappeared during cohort")
    statements = []
    totals = {}
    for identity, row in new.items():
        previous = old.get(identity, {})
        if previous and previous["family"] != row["family"]:
            raise ValueError("Statement classification changed")
        change = delta(previous, row, COUNTERS)
        if not change["calls"]:
            continue
        statements.append({"fingerprint": row["fingerprint"],
                           "family": row["family"], **change})
        family = totals.setdefault(row["family"], dict.fromkeys(COUNTERS, 0))
        for field, value in change.items():
            family[field] += value
    overall = {f: sum(row[f] for row in statements) for f in COUNTERS}
    wal = delta(before["wal"], after["wal"], ("bytes", "records", "fpi"))
    db = delta(before["db"], after["db"],
               ("commits", "rollbacks", "inserted", "updated", "deleted"))
    def normalized(values):
        return {k: round(v / completed, 4) for k, v in values.items()}
    return {
        "completedWorkflows": completed,
        "databaseDelta": db, "clusterWalDelta": wal,
        "statementTotals": overall,
        "perWorkflow": {"database": normalized(db),
                        "clusterWal": normalized(wal),
                        "statements": normalized(overall)},
        "families": [{"family": name, **values,
                      "perWorkflow": normalized(values)}
                     for name, values in sorted(totals.items(),
                         key=lambda pair: pair[1]["wal_bytes"], reverse=True)],
        "statementsByWal": sorted(statements, key=lambda row: row["wal_bytes"], reverse=True),
        "limitations": [
            "Database-wide top-level statement counters include background traffic.",
            "Cluster WAL includes all databases and background WAL; it is not additive with statement WAL.",
            "Family classification is heuristic; execution time is cumulative wall time, not CPU.",
            "Cumulative stats can lag; use identical capture boundaries and isolated projects.",
            "No zero-row-write inference: rows includes all returned or affected rows."
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    capture = sub.add_parser("snapshot")
    capture.add_argument("--output", required=True, type=Path)
    report = sub.add_parser("compare")
    report.add_argument("--before", required=True, type=Path)
    report.add_argument("--after", required=True, type=Path)
    report.add_argument("--completed", required=True, type=int)
    report.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "snapshot":
        result = snapshot()
    else:
        result = compare(json.loads(args.before.read_text()),
                         json.loads(args.after.read_text()), args.completed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

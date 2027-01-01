"""Paired pre-affinity/affinity native SSE benchmark on the same Linux runner.

Build both checkout solutions before running. Uses only disposable PostgreSQL
databases on the supplied CI service. Never target production PostgreSQL.
"""
import argparse
import concurrent.futures
import hashlib
import json
import os
import pathlib
import secrets
import socket
import statistics
import subprocess
import time
import urllib.request
from datetime import datetime, timezone

parser = argparse.ArgumentParser()
parser.add_argument("--baseline", required=True, type=pathlib.Path)
parser.add_argument("--candidate", required=True, type=pathlib.Path)
parser.add_argument("--output", required=True, type=pathlib.Path)
parser.add_argument("--count", type=int, default=1000)
parser.add_argument("--processors", type=int, default=4)
parser.add_argument("--submitters", type=int, default=100)
parser.add_argument("--pg-port", type=int, default=55432)
args = parser.parse_args()
assert args.count >= 100 and args.processors >= 1 and args.submitters >= 1
out = args.output.resolve()
out.mkdir(parents=True, exist_ok=True)
token = secrets.token_hex(32)
key = secrets.token_hex(32)
topology = {"region": "eastus", "nodeId": "node-01", "labels": {"network": "private"}}
pools = json.dumps({hashlib.sha256(key.encode()).hexdigest(): topology})
pg_env = dict(os.environ, PGPASSWORD="workflow_dev_only")
pg_base = ["psql", "-X", "-q", "-A", "-t", "-h", "127.0.0.1", "-p",
           str(args.pg_port), "-U", "workflow", "-v", "ON_ERROR_STOP=1"]
flags = {
    "WFC_HUB_PUSH_ENABLED": "true",
    "WFC_HUB_MATCHING_ENABLED": "true",
    "WFC_HUB_MATCHING_CANDIDATES_ENABLED": "true",
    "WFC_HUB_MATCHING_PARTITIONS": "4",
    "WFC_HUB_CLAIM_ADMISSION_ENABLED": "true",
    "WFC_HUB_CLAIM_ADMISSION_MODE": "demand",
    "WFC_HUB_BATCH_UNCONSTRAINED_CLAIMS": "true",
    "WFC_HUB_BATCH_HISTORY_ENABLED": "true",
    "WFC_HUB_NATIVE_EVENT_LANE_MODE": "subscriptions",
    "WFC_HUB_REUSE_SNAPSHOT_CONTRACTS": "true",
    "WFC_HUB_NATIVE_SKIP_EMPTY_SUBS_SQL": "false",
    "WFC_HUB_NATIVE_BULK_EVENT_SQL": "false",
    "WFC_HUB_NATIVE_BULK_ACTIVITIES": "false",
    "WFC_HUB_NATIVE_COMPACT_RECEIPT": "false",
    "WFC_HUB_METRICS_SAMPLER_ENABLED": "false",
    "WFC_HUB_PREPARE_HISTORY_BEFORE_TRANSACTION": "false",
    "WFC_HUB_DB_POOL": "12",
    "Logging__LogLevel__Default": "Warning",
}


def dump(name, obj):
    (out / name).write_text(json.dumps(obj, indent=2) + "\n")


def sql(db, statement):
    return subprocess.check_output(pg_base + ["-d", db, "-c", statement],
                                   env=pg_env, text=True).strip()


def prepare(db, migration_dir):
    sql("postgres", f"CREATE DATABASE {db}")
    # Only the pinned pre-affinity checkout uses unpaired SQL files.
    legacy = migration_dir.name == "sql"
    pattern = "[0-9][0-9][0-9]_*.sql" if legacy else "*.up.sql"
    migrations = sorted(migration_dir.glob(pattern))
    if not migrations:
        raise FileNotFoundError(f"No migrations found in {migration_dir}")
    for path in migrations:
        if legacy and path.name[:3] in {"023", "025", "026", "027"}:
            continue
        subprocess.run(pg_base + ["-d", db, "-f", str(path)], env=pg_env,
                       check=True, stdout=subprocess.DEVNULL)


def db_stats(db):
    return json.loads(sql(db, """SELECT row_to_json(s) FROM (
        SELECT xact_commit,xact_rollback,blks_read,blks_hit,tup_returned,
               tup_fetched,tup_inserted,tup_updated,tup_deleted,temp_bytes,deadlocks
        FROM pg_stat_database WHERE datname=current_database()) s"""))


def cpu_ticks(proc):
    # Linux /proc field 14 + 15; exclude child CPU and normalize by clock ticks.
    fields = pathlib.Path(f"/proc/{proc.pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def wait_until(fn, timeout, label, processes):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"{label}: process {process.pid} exited {process.returncode}")
        try:
            value = fn()
            if value:
                return value
        except (OSError, ValueError):
            pass
        time.sleep(.5)
    raise TimeoutError(label)


def run_stage(stage, root, mode):
    root = root.resolve()
    # The pinned pre-affinity checkout predates the repository restructure.
    if (root / "scaling/WorkflowCore.Scaling.slnx").is_file():
        migration_dir = root / "scaling/sql"
        runtime_dir = "scaling/src"
        onboarding_dir = "scaling/sample/onboarding"
    else:
        migration_dir = root / "migrations"
        runtime_dir = "src/runtime"
        onboarding_dir = "samples/onboarding/dotnet"
    db = "wfc_affinity_" + secrets.token_hex(5)
    run_prefix = "affinity-" + stage + "-" + secrets.token_hex(4)
    processes, handles = [], []
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    env = {k: v for k, v in os.environ.items() if not k.startswith("WFC_")}
    env.update(flags)
    env.update({"WFC_HUB_AUTH_TOKEN": token, "WFC_HUB_URL": base,
                "WFC_HUB_MATCHING_ADVERTISE_URL": base, "WFC_HUB_MATCHING_PEERS": base,
                "WFC_HUB_MATCHING_NODE_ID": "bench-hub",
                "ASPNETCORE_URLS": base,
                "WFC_PG": f"Host=127.0.0.1;Port={args.pg_port};Database={db};Username=workflow;Password=workflow_dev_only"})
    if mode in ("required", "preferred"):
        env.update({"WFC_HUB_PROCESSOR_AFFINITY_ENABLED": "true",
                    "WFC_HUB_EXTENDED_AFFINITY_ENABLED": "true",
                    "WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS": pools})

    def request(path, data=None):
        req = urllib.request.Request(base + path,
            data=None if data is None else json.dumps(data).encode(),
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as response:
            return json.load(response)

    def launch(name, dll, process_env):
        handle = (out / f"{stage}-{name}.log").open("w")
        handles.append(handle)
        proc = subprocess.Popen(["dotnet", str(root / dll)], cwd=root, env=process_env,
                                stdout=handle, stderr=subprocess.STDOUT)
        processes.append(proc)
        return proc

    def workload(run, count):
        def submit(i):
            response = request("/api/hub/workflows", {
                "hubId": "onboarding", "definitionId": "tenant-onboarding", "version": 5,
                "runId": run, "idempotencyKey": f"{run}:{i}",
                "input": {"tenantId": f"{run}-{i}"}})
            assert response["workflowId"], response
        started = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(count,args.submitters)) as pool:
            list(pool.map(submit, range(count)))
        def finished():
            summary = request(f"/api/hub/runs/{run}/summary")
            if summary["failed"]:
                raise AssertionError(summary)
            return summary if summary["total"] == summary["completed"] == count else None
        summary = wait_until(finished, 900, f"{run} completion", processes)
        elapsed = time.monotonic() - started
        def stamp(v): return datetime.fromisoformat(v.replace("Z", "+00:00"))
        durable = (stamp(summary["lastCompletedAt"]) - stamp(summary["firstCreatedAt"])).total_seconds()
        assert durable > 0 and summary["p95CompletionMs"] is not None and summary["p99CompletionMs"] is not None
        return summary, elapsed, durable

    try:
        prepare(db, migration_dir)
        hub = launch("hub", f"{runtime_dir}/WorkflowCore.Hub.Server/bin/Release/net10.0/WorkflowCore.Hub.Server.dll", env)
        wait_until(lambda: request("/health/ready").get("status") == "ready", 60, "Hub ready", processes)
        for i in range(args.processors):
            worker_env = dict(env, WORKFLOW_WORKERS="8", ACTIVITY_WORKERS="8",
                              WFC_HUB_WORKER_HUB="onboarding", WFC_SAMPLE_PROVISION_DELAY_MS="0",
                              WFC_HUB_PUSH_TRUSTED_OWNERS=base)
            if mode in ("required", "preferred"):
                worker_env.update({"WFC_SAMPLE_FAILOVER_AFFINITY": mode,
                    "WFC_PROCESSOR_REGION": "eastus", "WFC_PROCESSOR_NODE_ID": "node-01",
                    "WFC_PROCESSOR_LABELS": json.dumps(topology["labels"]),
                    "WFC_PROCESSOR_TOPOLOGY_KEY": key})
                worker_env.pop("WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS", None)
            launch(f"worker-{i}", f"{onboarding_dir}/WorkflowCore.Provisioner.Host/bin/Release/net10.0/WorkflowCore.Provisioner.Host.dll", worker_env)
        def ready():
            d = request("/api/hub/workers/transport-diagnostics")
            return d if d["candidateEnabled"] and d["pushConnected"] >= args.processors else None
        dump(f"{stage}-ready.json", wait_until(ready, 90, "processor sessions", processes))
        workload(run_prefix+"-warm", 40)
        # Stats collectors are asynchronous. Keep snapshots outside the measured window.
        time.sleep(1.5)
        before = db_stats(db)
        cpu_before = [cpu_ticks(p) for p in processes]
        run = run_prefix + "-measured"
        summary, wall, durable = workload(run, args.count)
        cpu_after = [cpu_ticks(p) for p in processes]
        time.sleep(1.5)
        after = db_stats(db)
        audit = json.loads(sql(db, f"""SELECT json_build_object('workflows',count(*),
            'completed',count(*) FILTER (WHERE state=2),'extraAttempts',
            (SELECT COALESCE(sum(GREATEST(t.attempts-1,0)),0) FROM wfc_scale.hub_task t
              JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='{run}'),
            'unfinishedTasks',(SELECT count(*) FROM wfc_scale.hub_task t
              JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='{run}' AND t.state<>2))
            FROM wfc_scale.hub_workflow WHERE run_id='{run}'"""))
        assert audit["workflows"] == audit["completed"] == args.count and audit["unfinishedTasks"] == 0, audit
        assert audit["extraAttempts"] == 0, audit
        if mode != "baseline":
            placement = json.loads(sql(db, f"""SELECT json_build_object('activities',count(*),
                'pinned',count(*) FILTER (WHERE t.required_region IS NOT NULL OR t.preferred_region IS NOT NULL),
                'invalid',count(*) FILTER (WHERE
                    (t.required_region IS NOT NULL OR t.preferred_region IS NOT NULL)
                    AND (t.affinity_policy_lease_epoch IS DISTINCT FROM t.epoch OR
                         t.affinity_policy_lease_region IS DISTINCT FROM 'eastus' OR
                         t.affinity_policy_lease_node_id IS DISTINCT FROM 'node-01' OR
                         NOT COALESCE(t.affinity_policy_lease_labels @> '{{"network":"private"}}'::jsonb,false))))
                FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
                WHERE w.run_id='{run}' AND t.task_type='provision-tenant'"""))
            assert placement["activities"] == args.count and placement["invalid"] == 0, placement
            assert placement["pinned"] == (args.count if mode in ("required","preferred") else 0), placement
            audit["placement"] = placement
        dump(f"{stage}-summary.json",summary)
        row = {"stage":stage,"mode":mode,"runId":run,"gitSha":subprocess.check_output(
            ["git","rev-parse","HEAD"],cwd=root,text=True).strip(),
            "completed":args.count,"durableSeconds":durable,"wallSeconds":wall,
            "throughputWorkflowsPerSec":args.count/durable,"workflowP95Ms":summary["p95CompletionMs"],
            "workflowP99Ms":summary["p99CompletionMs"],"audit":audit,
            "hubCpuSeconds":cpu_after[0]-cpu_before[0],
            "processorCpuSeconds":sum(cpu_after[1:])-sum(cpu_before[1:]),
            "postgresStatsBefore":before,"postgresStatsAfter":after,
            "postgresDelta":{k:after[k]-before[k] for k in before}}
        dump(f"{stage}.json",row)
        print(json.dumps(row),flush=True)
        return row
    finally:
        for p in reversed(processes):
            if p.poll() is None:
                p.terminate()
        for p in reversed(processes):
            try:
                p.wait(timeout=35)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        for handle in handles:
            handle.close()
        sql("postgres",f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


dump("manifest.json",{"startedUtc":datetime.now(timezone.utc).isoformat(),
    "count":args.count,"processors":args.processors,"submitters":args.submitters,
    "flags":flags,"baseline":str(args.baseline),"candidate":str(args.candidate)})
rows = []
for stage,root,mode in [("base1",args.baseline,"baseline"),("off1",args.candidate,"off"),
                        ("off2",args.candidate,"off"),("base2",args.baseline,"baseline"),
                        ("required",args.candidate,"required"),("preferred",args.candidate,"preferred")]:
    rows.append(run_stage(stage,root,mode))
    dump("partial.json",rows)

def median(mode, key):
    return statistics.median(r[key] for r in rows if r["mode"]==mode)

metrics = ["throughputWorkflowsPerSec","workflowP95Ms","workflowP99Ms"]
ratios = {key: median("off",key)/median("baseline",key) for key in metrics}
# Initial CI screening budgets; not a production SLO. Never compare unrelated runners.
passed = ratios[metrics[0]] >= .80 and ratios[metrics[1]] <= 1.35 and ratios[metrics[2]] <= 1.35
report = {"rows":rows,"offToBaselineMedianRatios":ratios,
          "screeningBudgets":{"minThroughputRatio":.80,"maxP95Ratio":1.35,"maxP99Ratio":1.35},
          "unconstrainedScreenPassed":passed}
dump("report.json",report)
lines = ["# Processor affinity ABBA qualification","",
         "| Stage | Workflows/s | p95 ms | p99 ms | Hub CPU s | Processor CPU s |",
         "| --- | ---: | ---: | ---: | ---: | ---: |"]
for r in rows:
    lines.append(f"| {r['stage']} | {r['throughputWorkflowsPerSec']:.2f} | {r['workflowP95Ms']:.2f} | {r['workflowP99Ms']:.2f} | {r['hubCpuSeconds']:.2f} | {r['processorCpuSeconds']:.2f} |")
lines += ["",f"Unconstrained regression screen: **{'PASS' if passed else 'FAIL'}**", "",
          "Required/preferred arms have eligible preferred processors; these are nominal placement costs, not fallback-delay measurements.",
          "The baseline is the pre-affinity SSE commit, not a later gRPC or multi-Hub golden experiment."]
(out/"report.md").write_text("\n".join(lines)+"\n")
print("\n".join(lines),flush=True)
if not passed:
    raise SystemExit(1)

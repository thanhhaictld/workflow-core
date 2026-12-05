#!/usr/bin/env python3
"""Summarize combined P0.1–P0.3 20k regression experiment; never treat CI success as promotion."""
import json
import statistics
import sys
from pathlib import Path

STAGES = ("off1", "on1", "on2", "off2")
METRICS = ("throughputWorkflowsPerSec", "workflowP95Ms", "workflowP99Ms",
           "clusterWalBytesPerWorkflow", "completionWalBytesPerWorkflow",
           "admissionWalBytesPerWorkflow", "sqlCallsPerWorkflow",
           "pgCpuMsPerWorkflow", "hubCpuMsPerWorkflow",
           "storedReceiptBytesPerTask", "subscriptionDeleteCallsPerWorkflow",
           "subscriptionMatchCallsPerWorkflow", "subscriptionSqlCallsPerWorkflow",
           "admissionCallsPerWorkflow", "admissionRowsPerCall", "dbCommitsPerWorkflow", "admissionExecMsPerWorkflow",
           "durableHistoryEvents", "completedTasks")

def summarize(folder):
    def read(name):
        return json.loads((folder / (name + ".json")).read_text())
    rows = []
    for stage in STAGES:
        r = read(stage)
        if r["stage"] != stage or any(r[k] != stage.startswith("on") for k in ("crossWorkerBatch", "compactReceipt", "skipEmptySubs")):
            raise ValueError("Incorrect ABBA stage configuration")
        if r["completed"] != 20000 or r["failed"] or r["extraTaskAttempts"]:
            raise ValueError("Invalid measured cohort")
        p = read(stage + "-write")
        if p["completedWorkflows"] != r["completed"]:
            raise ValueError("Attribution denominator mismatch")
        families = {x["family"]: x for x in p["families"]}
        for name in ("task_completion", "task_admission"):
            if name not in families or not families[name]["calls"]:
                raise ValueError("Missing task lifecycle attribution: " + name)
        def family_calls(name):
            return families.get(name, {}).get("calls", 0) / r["completed"]
        deletes = family_calls("subscription_delete")
        matches = family_calls("subscription_match")
        if stage.startswith("off") and (deletes < 4 or matches < 2):
            raise ValueError("Baseline missing expected subscription SQL")
        if stage.startswith("on") and (matches > 0.01 or deletes > 1.01 or deletes < 0.99):
            raise ValueError("Optimized subscription SQL not reflected in measured counters")
        admission = families["task_admission"]
        before, after = read(stage + "-before"), read(stage + "-after")
        cpu = {k: after[k]["cpuUsec"] - before[k]["cpuUsec"]
               for k in ("postgres", "hub1", "hub2")}
        if min(cpu.values()) < 0:
            raise ValueError("CPU counter reset")
        r.update(clusterWalBytesPerWorkflow=p["perWorkflow"]["clusterWal"]["bytes"],
                 completionWalBytesPerWorkflow=families["task_completion"]["perWorkflow"]["wal_bytes"],
                 admissionWalBytesPerWorkflow=families["task_admission"]["perWorkflow"]["wal_bytes"],
                 sqlCallsPerWorkflow=p["perWorkflow"]["statements"]["calls"],
                 pgCpuMsPerWorkflow=cpu["postgres"]/1000/r["completed"],
                 hubCpuMsPerWorkflow=(cpu["hub1"]+cpu["hub2"])/1000/r["completed"],
                 storedReceiptBytesPerTask=r["receiptBytes"]/r["completedTasks"],
                 subscriptionDeleteCallsPerWorkflow=deletes,
                 subscriptionMatchCallsPerWorkflow=matches,
                 subscriptionSqlCallsPerWorkflow=deletes+matches,
                 admissionCallsPerWorkflow=admission["calls"]/r["completed"],
                 admissionRowsPerCall=admission["rows"]/admission["calls"],
                 dbCommitsPerWorkflow=p["perWorkflow"]["database"]["commits"],
                 admissionExecMsPerWorkflow=admission["total_exec_time"]/r["completed"])
        rows.append(r)
    off, on = [rows[0], rows[3]], [rows[1], rows[2]]
    def percent(a, b):
        return 100*(b/a-1) if a else None
    comparison = {}
    drift = {}
    for key in METRICS:
        a = statistics.mean(x[key] for x in off)
        b = statistics.mean(x[key] for x in on)
        comparison[key] = {"off": a, "on": b, "changePercent": percent(a,b)}
        drift[key] = percent(off[0][key],off[1][key])
    gate_metrics = ("clusterWalBytesPerWorkflow", "sqlCallsPerWorkflow",
                    "admissionCallsPerWorkflow", "dbCommitsPerWorkflow",
                    "throughputWorkflowsPerSec", "workflowP95Ms", "workflowP99Ms")
    stable = all(drift[k] is not None and abs(drift[k]) <= 20 for k in gate_metrics)
    changes = {k: v["changePercent"] for k,v in comparison.items()}
    target = changes["admissionCallsPerWorkflow"] is not None and changes["admissionCallsPerWorkflow"] <= -10
    total_calls = changes["dbCommitsPerWorkflow"] is not None and changes["dbCommitsPerWorkflow"] <= -3
    wal_ok = changes["clusterWalBytesPerWorkflow"] is not None and changes["clusterWalBytesPerWorkflow"] <= 5
    latency = all(changes[k] is not None and changes[k] <= 5
                  for k in ("workflowP95Ms", "workflowP99Ms"))
    throughput = changes["throughputWorkflowsPerSec"] is not None and changes["throughputWorkflowsPerSec"] >= -5
    same_work = all(len({x[k] for x in rows}) == 1 for k in ("durableHistoryEvents", "completedTasks"))
    receipt_fixed = all(x["storedReceiptBytesPerTask"] > 0 for x in rows)
    wal_gain = changes["clusterWalBytesPerWorkflow"] is not None and changes["clusterWalBytesPerWorkflow"] <= -10
    sql_gain = changes["sqlCallsPerWorkflow"] is not None and changes["sqlCallsPerWorkflow"] <= -5
    pg_cpu_ok = changes["pgCpuMsPerWorkflow"] is not None and changes["pgCpuMsPerWorkflow"] <= 5
    hub_cpu_ok = changes["hubCpuMsPerWorkflow"] is not None and changes["hubCpuMsPerWorkflow"] <= 5
    gates = {"stableOffControls": stable, "admissionCallsReductionAtLeast10Percent": target,
             "databaseCommitsReductionAtLeast3Percent": total_calls,
             "clusterWalRegressionAtMost5Percent": wal_ok,
             "receiptPayloadPresent": receipt_fixed,
             "clusterWalReductionAtLeast10Percent": wal_gain,
             "totalSqlCallsReductionAtLeast5Percent": sql_gain,
             "pgCpuRegressionAtMost5Percent": pg_cpu_ok,
             "hubCpuRegressionAtMost5Percent": hub_cpu_ok,
             "latencyRegressionAtMost5Percent": latency,
             "throughputRegressionAtMost5Percent": throughput, "sameDurableWorkCounts": same_work}
    verdict = "candidate-for-further-validation" if all(gates.values()) else "do-not-promote"
    result = {"experiment": "20k per arm: all P0.1–P0.3 OFF versus all ON", "stages": rows, "comparison": comparison,
              "offControlDriftPercent": drift, "gates": gates, "verdict": verdict,
              "limitations": "Shared runner; four 20,000-workflow cohorts; no routed activities or external effects. SQL families are heuristic; admission rows/call is a proxy, database commits include background traffic. Correctness suite does not prove combined crash/lost-response failover. CPU and WAL windows differ."}
    (folder/"comparison.json").write_text(json.dumps(result,indent=2)+"\n")
    lines = ["# P0 combined 20k regression ABBA", "", "| Metric | OFF mean | ON mean | Change | OFF drift |",
             "|---|---:|---:|---:|---:|"]
    def fmt(v):
        return "n/a" if v is None else f"{v:+.2f}%"
    for k,m in comparison.items():
        lines.append(f"| {k} | {m['off']:,.3f} | {m['on']:,.3f} | {fmt(m['changePercent'])} | {fmt(drift[k])} |")
    lines += ["", f"Verdict: **{verdict}**", "", *[f"- {k}: {v}" for k,v in gates.items()],
              "", result["limitations"], "Runtime defaults stay OFF."]
    (folder/"summary.md").write_text("\n".join(lines)+"\n")
    print("\n".join(lines))

if __name__ == "__main__":
    summarize(Path(sys.argv[1]))

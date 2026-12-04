#!/usr/bin/env python3
"""Summarize single-flag empty-subscription experiment; never treat CI success as promotion."""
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
           "durableHistoryEvents", "completedTasks")

def summarize(folder):
    def read(name):
        return json.loads((folder / (name + ".json")).read_text())
    rows = []
    for stage in STAGES:
        r = read(stage)
        if r["stage"] != stage or r["skipEmptySubs"] != stage.startswith("on") or r["compactReceipt"] is not True:
            raise ValueError("Incorrect ABBA stage configuration")
        if r["completed"] != 1000 or r["failed"] or r["extraTaskAttempts"]:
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
        if stage.startswith("off") and (deletes <= 0 or matches <= 0):
            raise ValueError("Baseline is missing subscription SQL attribution")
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
                 subscriptionSqlCallsPerWorkflow=deletes+matches)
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
                    "subscriptionSqlCallsPerWorkflow",
                    "throughputWorkflowsPerSec", "workflowP95Ms", "workflowP99Ms")
    stable = all(drift[k] is not None and abs(drift[k]) <= 20 for k in gate_metrics)
    changes = {k: v["changePercent"] for k,v in comparison.items()}
    target = changes["subscriptionSqlCallsPerWorkflow"] is not None and changes["subscriptionSqlCallsPerWorkflow"] <= -50
    total_calls = changes["sqlCallsPerWorkflow"] is not None and changes["sqlCallsPerWorkflow"] <= -5
    wal_ok = changes["clusterWalBytesPerWorkflow"] is not None and changes["clusterWalBytesPerWorkflow"] <= 5
    latency = all(changes[k] is not None and changes[k] <= 5
                  for k in ("workflowP95Ms", "workflowP99Ms"))
    throughput = changes["throughputWorkflowsPerSec"] is not None and changes["throughputWorkflowsPerSec"] >= -5
    same_work = all(len({x[k] for x in rows}) == 1 for k in ("durableHistoryEvents", "completedTasks"))
    receipt_fixed = all(x["compactReceipt"] and x["storedReceiptBytesPerTask"] > 0 for x in rows)
    gates = {"stableOffControls": stable, "subscriptionSqlReductionAtLeast50Percent": target,
             "totalSqlCallsReductionAtLeast5Percent": total_calls,
             "clusterWalRegressionAtMost5Percent": wal_ok,
             "compactReceiptFixed": receipt_fixed,
             "latencyRegressionAtMost5Percent": latency,
             "throughputRegressionAtMost5Percent": throughput, "sameDurableWorkCounts": same_work}
    verdict = "candidate-for-further-validation" if all(gates.values()) else "do-not-promote"
    result = {"experiment": "skip empty subscription SQL only; compact receipt fixed ON", "stages": rows, "comparison": comparison,
              "offControlDriftPercent": drift, "gates": gates, "verdict": verdict,
              "limitations": "Shared runner; measured offboarding has no subscriptions or routed activities. Event correctness is covered by a separate native integration job. No failover or external-effect validation. SQL families are heuristic; CPU and WAL windows differ."}
    (folder/"comparison.json").write_text(json.dumps(result,indent=2)+"\n")
    lines = ["# P0.2 empty subscription SQL ABBA", "", "| Metric | OFF mean | ON mean | Change | OFF drift |",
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

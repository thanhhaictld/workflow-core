"""CI-only destructive fault test on a dedicated golden Compose project.

No SQL writes or forced lease expiration. Stop the exact Hub/processor at an
observed post-commit window; prove recovery from persisted state and real TTL.
"""
import argparse
import datetime as dt
import json
import re
import subprocess
import time
import urllib.request
import urllib.error
import uuid
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--project", required=True)
p.add_argument("--window", choices=["hub-before-ack", "processor-after-ack"], required=True)
p.add_argument("--url", default="http://127.0.0.1:5110")
p.add_argument("--env-file", required=True)
p.add_argument("--output", required=True)
p.add_argument("--transport", choices=["sse","grpc"],default="sse")
p.add_argument("--connectivity",choices=["owner","distributed"],default="owner")
p.add_argument("--stop-mode",choices=["crash","graceful"],default="crash")
a = p.parse_args()
assert re.fullmatch(r"wfc-direct-fault-[a-z0-9-]+", a.project), "Dedicated CI lab required"
out = Path(a.output)
out.mkdir(parents=True, exist_ok=True)
token = next(x.split("=", 1)[1].strip() for x in Path(a.env_file).read_text().splitlines()
             if x.startswith("WFC_HUB_AUTH_TOKEN="))
run_id = "direct-fault-" + uuid.uuid4().hex
evidence = {"window": a.window, "stopMode": a.stop_mode, "runId": run_id, "submitted": []}

def save():
    (out / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")

def docker(*args, timeout=30):
    r = subprocess.run(["docker", *args], text=True, capture_output=True, timeout=timeout)
    if r.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {r.stderr}")
    return r.stdout.strip()

def containers(service):
    return docker("ps", "-q", "--filter", f"label=com.docker.compose.project={a.project}",
                  "--filter", f"label=com.docker.compose.service={service}").splitlines()

def inspect(cid):
    return json.loads(docker("inspect", cid))[0]

def sql(q):
    return json.loads(docker("exec", pg, "psql", "-X", "-U", "workflow", "-d", "workflow",
                             "-At", "-v", "ON_ERROR_STOP=1", "-c", q))

def http(path, body=None):
    req = urllib.request.Request(a.url + path, data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()

def eventually(fn, seconds, message):
    until = time.monotonic() + seconds
    last = None
    while time.monotonic() < until:
        try:
            last = fn()
            if last:
                return last
        except (urllib.error.URLError, TimeoutError) as e:
            last = str(e)
        time.sleep(0.5)
    raise AssertionError(f"{message}: {last}")

def submit(i):
    body = {"hubId": "policy-benchmark", "definitionId": "policy-unordered", "version": 1,
            "runId": run_id, "idempotencyKey": f"{run_id}:{i}", "input": {"resourceId": f"account-{i % 8}"}}
    def attempt():
        status, data = http("/api/hub/workflows", body)
        if status == 202:
            return str(uuid.UUID(data["workflowId"]))
        assert status in (408, 429) or status >= 500, (status, data)
    wid = eventually(attempt, 45, "submission did not succeed")
    evidence["submitted"].append(wid)
    save()
    return wid

def state(task, activity):
    return sql(f"""
      SELECT json_build_object('task',t.id,'workflow',w.id,'state',t.state,'epoch',t.epoch,
        'owner',t.owner,'lastOwner',t.last_owner,'leaseUntil',t.lease_until,
        'live',t.lease_until>clock_timestamp(),'dbUtc',clock_timestamp(),
        'revision',w.revision,'workflowState',w.state,'partition',t.partition_id,
        'matchingPartition',t.partition_id%c.partition_count,
        'ownerEpoch',o.epoch,'matchingOwner',o.owner_id,'ownerLeaseUntil',o.lease_until,
        'activityState',act.state,'activityEpoch',act.epoch,'activityAttempts',act.attempts,
        'activityResult',act.result_json,
        'resultEvents',(SELECT count(*) FROM wfc_scale.hub_workflow_event e
             WHERE e.task_id=act.id AND e.event_type='ActivityResultReceived'),
        'inboxRows',(SELECT count(*) FROM wfc_scale.hub_native_inbox i
             WHERE i.workflow_id=w.id AND i.kind='Activity' AND i.source_key=act.dispatch_key),
        'consumedRows',(SELECT count(*) FROM wfc_scale.hub_native_inbox i
             WHERE i.workflow_id=w.id AND i.kind='Activity' AND i.source_key=act.dispatch_key AND i.consumed),
        'claimEvents',(SELECT COALESCE(json_agg(e.payload ORDER BY e.id),'[]'::json) FROM wfc_scale.hub_workflow_event e
             WHERE e.task_id=t.id AND e.event_type='WorkflowTaskClaimed'))
      FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
      JOIN wfc_scale.hub_task act ON act.id='{activity}' AND act.workflow_id=w.id
      JOIN wfc_scale.hub_matching_partition_config c ON c.hub_id=w.hub_id
      LEFT JOIN wfc_scale.hub_matching_partition_owner o ON o.hub_id=w.hub_id AND o.matching_partition=t.partition_id%c.partition_count
      WHERE t.id='{task}' AND w.run_id='{run_id}' AND t.task_type='__native_workflow__';
    """)

pg, = containers("postgres")
hubs = containers("hub") + containers("hub-2")
workers = containers("processor")
assert len(hubs) == 2 and len(workers) == 16, (hubs, workers)
victims = hubs if a.window == "hub-before-ack" else workers
for cid in hubs + workers:
    config = inspect(cid)["Config"]
    assert "WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true" in config["Env"]
    assert f"WFC_HUB_DIRECT_TEST_FAULT_WINDOW={a.window}" in config["Env"]
    if a.transport=="grpc":
        assert "WFC_HUB_TRANSPORT=grpc" in config["Env"]
    if a.connectivity=="distributed":
        assert "WFC_HUB_CONNECTIVITY_MODE=distributed" in config["Env"]
marker = re.compile(r"DIRECT_FAULT_WINDOW " + a.window + r" ([0-9a-f-]{36}) ([0-9a-f-]{36})")
def find_window():
    for cid in victims:
        # Console.WriteLine writes to stdout. The exact target is identified by
        # the marker and confirmed against the authoritative PostgreSQL row.
        logs=docker("logs", cid, timeout=15)
        for match in marker.finditer(logs):
            task, activity = map(lambda x: str(uuid.UUID(x)), match.groups())
            if a.transport=="grpc":
                witness=(f"GRPC_FAULT_COMPLETION {activity} {task}" if a.window=="hub-before-ack"
                         else f"GRPC_FAULT_ACK {task} {activity}")
                if witness not in logs:
                    continue
            try:
                before = state(task, activity)
            except json.JSONDecodeError:
                continue
            if before["state"] == 1 and before["epoch"] == 1 and before["live"] and before["owner"] == "direct:" + task.replace("-", ""):
                assert before["activityState"] == 2 and before["resultEvents"] == before["inboxRows"] == 1
                assert before["activityAttempts"] == 1 and before["consumedRows"] == 0
                return cid, task, activity, before
    return None

try:
    # Submit small isolated batches until a genuine direct grant is observed.
    # A run that never exercises the new path is a failure, not a pass.
    found = None
    for i in range(24):
        submit(i)
        until = time.monotonic() + 2
        while time.monotonic() < until:
            found = find_window()
            if found:
                break
            time.sleep(0.2)
        if found:
            break
    assert found, "No committed direct continuation reached fault window"
    victim, task, activity, before = found
    evidence.update(victim=victim, task=task, activity=activity, before=before, transport=a.transport)
    save()
    # docker stop --time 0 may deliver SIGTERM before SIGKILL. A fast
    # shutdown handler can run in that interval, even with exit code 137.
    # Inject SIGKILL directly so crash and graceful scenarios are distinct.
    incarnation=inspect(victim)["State"]
    assert incarnation["Running"], "Victim stopped before fault injection"
    evidence["victimStartedAt"]=incarnation["StartedAt"]
    evidence["injectedSignal"]="SIGKILL" if a.stop_mode=="crash" else "SIGTERM"
    save()
    fault_start = time.monotonic()
    if a.stop_mode == "crash":
        docker("kill", "--signal", "SIGKILL", victim)
    else:
        docker("stop", "--signal", "SIGTERM", "--time", "45", victim, timeout=55)
    stopped=inspect(victim)["State"]
    assert not stopped["Running"], "Victim did not stop"
    evidence["victimExitCode"] = stopped["ExitCode"]
    evidence["stopSeconds"] = round(time.monotonic()-fault_start,3)
    evidence["stoppedAt"] = stopped["FinishedAt"]
    assert evidence["victimExitCode"] == (137 if a.stop_mode=="crash" else 0), evidence
    # Scope cleanup witnesses to this process incarnation, not retained
    # Docker logs from an earlier restart of the same container.
    logs=docker("logs","--since",incarnation["StartedAt"],victim)
    evidence["shutdownLogObserved"]="Application is shutting down..." in logs
    evidence["gracefulCleanupObserved"]=("MATCHING_GRACEFUL_RELEASE" in logs if a.window=="hub-before-ack"
        else "PROCESSOR_GRACEFUL_STOPPED" in logs)
    save()
    if a.stop_mode=="crash":
        assert not evidence["shutdownLogObserved"], "SIGKILL victim unexpectedly entered shutdown"
    if a.window=="hub-before-ack":
        witness=f"MATCHING_GRACEFUL_RELEASE policy-benchmark {before['matchingPartition']} {before['ownerEpoch']} {before['matchingOwner']}"
        assert (witness in logs)==(a.stop_mode=="graceful"),("matching owner release",witness)
    else:
        witness="PROCESSOR_GRACEFUL_STOPPED"
        assert (witness in logs)==(a.stop_mode=="graceful"),witness
        if a.stop_mode=="graceful":
            assert f"PROCESSOR_DIRECT_CANCELLED {task} 1" in logs,"Expected cooperative cancellation of in-flight continuation"
    evidence["survivingHubs"]=sum(inspect(h)["State"]["Running"] for h in hubs)
    evidence["survivingWorkers"]=sum(inspect(w)["State"]["Running"] for w in workers)
    assert evidence["survivingHubs"]==(1 if a.window=="hub-before-ack" else 2)
    assert evidence["survivingWorkers"]==(16 if a.window=="hub-before-ack" else 15)
    save()

    # Keep the survivor(s) busy while the abandoned lease is outstanding.
    # Do not mutate the database, shorten TTL, or restart the victim early.
    for i in range(len(evidence["submitted"]), len(evidence["submitted"]) + 8):
        submit(i)
    def recovered():
        row = state(task, activity)
        return row if row["state"] == 2 and row["workflowState"] == 2 and row["epoch"] >= 2 else None
    after = eventually(recovered, 180, "Original task not recovered with newer task epoch")
    evidence["after"] = after
    evidence["recoverySeconds"] = round(time.monotonic() - fault_start, 3)
    assert after["activityAttempts"] == 1 and after["activityEpoch"] == before["activityEpoch"], after
    assert after["activityResult"] == before["activityResult"], after
    assert after["resultEvents"] == after["inboxRows"] == after["consumedRows"] == 1, after
    assert after["lastOwner"] != before["owner"], after
    assert any(e["epoch"] == 1 and e["worker"] == before["owner"] for e in after["claimEvents"]), after
    assert any(e["epoch"] >= 2 and e["worker"] != before["owner"] for e in after["claimEvents"]), after
    if a.window == "hub-before-ack":
        assert after["ownerEpoch"] > before["ownerEpoch"] and after["matchingOwner"] != before["matchingOwner"], after

    # A zombie cannot renew or commit the old direct lease even with the latest
    # snapshot revision. Send real API requests; require fencing conflicts.
    code, _ = http(f"/api/hub/tasks/{task}/heartbeat", {"workerId": before["owner"], "epoch": 1})
    assert code == 409, code
    code, runtime = http(f"/api/hub/workflows/{after['workflow']}/native-runtime")
    assert code == 200 and runtime["status"] == "Complete", runtime
    code, _ = http(f"/api/hub/workflows/{after['workflow']}/native-commits", {
        "protocolVersion": 1, "workerId": before["owner"], "epoch": 1,
        "expectedRevision": runtime["revision"], "taskId": task,
        "snapshot": runtime["snapshot"], "status": "Complete", "runnable": False,
        "wakeAt": None, "consumedInbox": [], "subscriptions": [], "activities": [], "history": []})
    assert code == 409, code
    evidence["staleHeartbeatRejected"] = evidence["staleCommitRejected"] = True
    save()
    # All pre-fault and during-fault work must finish on survivors before
    # restarting the victim; otherwise this is restart, not failover.
    expected = len(evidence["submitted"])
    def all_complete():
        code, summary = http(f"/api/hub/runs/{run_id}/summary")
        if code != 200:
            return None
        assert summary["failed"] == 0, summary
        return summary if summary["total"] == summary["completed"] == expected else None
    evidence["survivorSummary"] = eventually(all_complete, 180, "Incomplete cohort while victim stopped")
    assert not inspect(victim)["State"]["Running"]
    save()
    docker("start", victim)
    submit(len(evidence["submitted"]))
    expected = len(evidence["submitted"])
    evidence["summary"] = eventually(all_complete, 180, "Incomplete workflow cohort after restart")
    audit = sql(f"""
      SELECT json_build_object('workflows',count(*),'completed',count(*) FILTER(WHERE w.state=2 AND w.native_status='Complete'),
          'businessCompleted',count(*) FILTER(WHERE w.native_snapshot#>>'{{Data,value,Completed}}'='true'),
          'badHistory',count(*) FILTER(WHERE
             (SELECT count(*) FROM wfc_scale.hub_workflow_event e WHERE e.workflow_id=w.id AND e.event_type='WorkflowCompleted')<>1 OR
             (SELECT count(*) FROM wfc_scale.hub_workflow_event e WHERE e.workflow_id=w.id AND e.event_type='ActivityResultReceived')<>1),
          'badInbox',count(*) FILTER(WHERE (SELECT count(*) FROM wfc_scale.hub_native_inbox i WHERE i.workflow_id=w.id AND i.kind='Activity' AND i.consumed)<>1),
          'activeTasks',count(*) FILTER(WHERE EXISTS(SELECT 1 FROM wfc_scale.hub_task t WHERE t.workflow_id=w.id AND t.state IN(0,1))))
      FROM wfc_scale.hub_workflow w WHERE w.run_id='{run_id}';
    """)
    evidence["audit"] = audit
    assert audit["workflows"] == audit["completed"] == audit["businessCompleted"] == expected, audit
    assert audit["badHistory"] == audit["badInbox"] == audit["activeTasks"] == 0, audit
    evidence["passed"] = True
    save()
    print(json.dumps(evidence, indent=2))
finally:
    save()

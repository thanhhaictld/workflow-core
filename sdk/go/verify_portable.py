"""Run a Go workflow through a durable timer, process restart, .NET activity and event."""

import json
import subprocess
import sys
import uuid
from pathlib import Path

from verify_mixed import request, wait_for


def verify(worker):
    wait_for(
        lambda: request("definitions"),
        lambda definitions: any(item["definitionId"] == "go-portable-sequence" for item in definitions),
        "Go definition registration",
    )
    workflow_id = request("workflows", {
        "hubId": "go-experiment", "definitionId": "go-portable-sequence", "version": 1,
        "idempotencyKey": str(uuid.uuid4()), "input": {"value": 41, "waitSeconds": 12},
    })["workflowId"]
    path = f"workflows/{workflow_id}"
    runtime = lambda: request(f"{path}/native-runtime")
    history = lambda: request(f"{path}/history")

    waiting = wait_for(runtime, lambda record: record["revision"] == 1, "persisted timer")
    assert waiting["snapshot"]["step"] == 0, waiting
    subprocess.run(["docker", "stop", worker], check=True)
    try:
        wait_for(history, lambda events: any(e["eventType"] == "TimerFired" for e in events), "timer while Go is down")
        assert runtime()["revision"] == 1
    finally:
        subprocess.run(["docker", "start", worker], check=True)

    awaiting_event = wait_for(runtime, lambda record: (record["snapshot"] or {}).get("step") == 2, ".NET activity result")
    assert awaiting_event["revision"] == 3, awaiting_event
    trace = request(f"{path}/trace")
    activity, = [entry for entry in trace if entry["activityType"] == "dotnet-increment"]
    attempt, = activity["attempts"]
    assert attempt["outcome"] == "Completed", activity
    release = {"approved": True}
    request("hubs/go-experiment/events", {
        "eventName": "release", "eventKey": workflow_id, "idempotencyKey": str(uuid.uuid4()), "data": release,
    })
    completed = wait_for(runtime, lambda record: record["status"] == "Complete", "Go final commit")
    assert completed["revision"] == 4 and completed["inbox"] == [], completed
    assert completed["snapshot"]["data"] == {"value": 42, "runtime": "dotnet", "release": release}, completed
    events = history()
    assert [e["stepIndex"] for e in events if e["eventType"] == "StepCompleted"] == [0, 1, 2], events
    assert sum(e["eventType"] == "TimerFired" for e in events) == 1, events
    evidence = {"workflowId": workflow_id, "runtime": completed, "history": events, "activity": activity}
    output = Path("artifacts/go-worker/portable-results.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(f"Verified Go restart and .NET activity for {workflow_id} at revision 4")


if __name__ == "__main__":
    verify(sys.argv[1])

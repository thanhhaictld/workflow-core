"""Exercise a portable workflow across a worker restart and event delivery."""
import argparse
import json
import os
import uuid
from pathlib import Path

from verify_mixed import request, wait_for


def stage(report):
    wait_for(
        lambda: request("definitions"),
        lambda entries: any(entry["hubId"] == "go-experiment"
                            and entry["definitionId"] == "portable-double" for entry in entries),
        "portable workflow registration",
    )
    workflow_id = request("workflows", {
        "hubId": "go-experiment",
        "definitionId": "portable-double",
        "version": 1,
        "idempotencyKey": str(uuid.uuid4()),
        "input": {"seed": 21, "failFirst": False},
    })["workflowId"]
    runtime = wait_for(
        lambda: request(f"workflows/{workflow_id}/native-runtime"),
        lambda value: (value["snapshot"] or {}).get("stepIndex") == 2
                      and value["snapshot"]["status"] == "Waiting",
        "persisted portable event subscription",
    )
    data = runtime["snapshot"]["data"]
    assert data == {"seed": 21, "failFirst": False, "doubled": 42, "runtime": "go"}, data
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps({"workflowId": workflow_id, "waitingRevision": runtime["revision"]}) + "\n")
    print(f"Portable workflow {workflow_id} is waiting durably for an event")


def finish(report):
    evidence = json.loads(report.read_text())
    path = f"workflows/{evidence['workflowId']}"
    waiting = request(f"{path}/native-runtime")
    assert waiting["revision"] == evidence["waitingRevision"], waiting
    request("hubs/go-experiment/events", {
        "eventName": "portable-approve",
        "eventKey": "double",
        "data": {"accepted": True},
        "idempotencyKey": str(uuid.uuid4()),
    })
    status = wait_for(
        lambda: request(path),
        lambda value: value["state"] in {"Complete", "Failed", "Terminated"},
        "portable workflow completion after event delivery",
    )
    assert status["state"] == "Complete", status
    runtime = request(f"{path}/native-runtime")
    expected = {"seed": 21, "failFirst": False, "doubled": 42, "runtime": "go", "approved": {"accepted": True}}
    assert runtime["inbox"] == [] and runtime["snapshot"]["data"] == expected, runtime
    assert runtime["snapshot"]["status"] == "Complete" and runtime["revision"] > waiting["revision"], runtime

    history = request(f"{path}/history")
    completed = [entry["stepIndex"] for entry in history if entry["eventType"] == "StepCompleted"]
    event_types = [entry["eventType"] for entry in history]
    assert completed == [0, 1, 2], completed
    assert event_types.count("TimerScheduled") == event_types.count("TimerFired") == 1, event_types
    assert event_types.count("ActivityResultReceived") == 1, event_types
    evidence.update({"completedRevision": runtime["revision"], "data": expected, "stepIndexes": completed})
    report.write_text(json.dumps(evidence, indent=2) + "\n")
    print("Verified portable workflow completion after a durable timer, restart, and external event")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["stage", "finish"])
    args = parser.parse_args()
    report = Path(os.getenv("WFC_PORTABLE_VERIFY_RESULTS", "artifacts/go-worker/portable-results.json"))
    if args.phase == "stage":
        stage(report)
    else:
        finish(report)


if __name__ == "__main__":
    main()

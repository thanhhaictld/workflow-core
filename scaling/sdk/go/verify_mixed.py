"""Verify durable .NET → Go → .NET progression through the Hub management API."""
import json
import os
import time
import urllib.request
import uuid
from pathlib import Path


HUB = os.getenv("WFC_MIXED_VERIFY_URL", "http://127.0.0.1:5110")
TOKEN = os.getenv("WFC_MIXED_VERIFY_TOKEN") or next(
    line.split("=", 1)[1]
    for line in Path("scaling/observability/.env.example").read_text().splitlines()
    if line.startswith("WFC_HUB_AUTH_TOKEN=")
)


def request(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{HUB}/api/hub/{path}", data=data,
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as response:
        content = response.read()
        return json.loads(content) if content else None


def wait_for(read, done, description, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = read()
        if done(value):
            return value
        time.sleep(0.25)
    raise AssertionError(f"Timed out waiting for {description}")


def verify(seed, fail_first):
    workflow_id = request("workflows", {
        "hubId": "go-experiment",
        "definitionId": "mixed-double",
        "version": 1,
        "idempotencyKey": str(uuid.uuid4()),
        "input": {"seed": seed, "failFirst": fail_first},
    })["workflowId"]
    path = f"workflows/{workflow_id}"

    status = wait_for(
        lambda: request(path), lambda value: value["state"] in {"Complete", "Failed", "Terminated"},
        f"mixed workflow {workflow_id}",
    )
    assert status["state"] == "Complete", status

    runtime = request(f"{path}/native-runtime")
    data = runtime["snapshot"]["data"]
    assert runtime["inbox"] == [], runtime["inbox"]
    assert data == {
        "seed": seed, "failFirst": fail_first, "prepared": seed + 1,
        "doubled": (seed + 1) * 2, "runtime": "go", "final": (seed + 1) * 2 + 1,
    }, data

    history = request(f"{path}/history")
    steps = [item["stepIndex"] for item in history if item["eventType"] == "StepCompleted"]
    assert steps == [0, 1, 2], steps
    results = [item for item in history if item["eventType"] == "ActivityResultReceived"]
    assert len(results) == (2 if fail_first else 1), results

    trace = request(f"{path}/trace")
    activities = [step for step in trace if step["activityType"] == "workflow-double"]
    assert len(activities) == len(results), activities
    assert len({step["dispatchKey"] for step in activities}) == len(activities), activities
    assert len({step["executionPointerId"] for step in activities}) == 1, activities

    errors = []
    for step in activities:
        assert step["stepIndex"] == 1 and step["state"] == "Completed", step
        assert len(step["attempts"]) == 1 and step["attempts"][0]["attemptNumber"] == 1, step
        assert step["attempts"][0]["outcome"] == "Completed", step
        reply = request(f"tasks/{step['taskId']}")["result"]
        assert reply["dispatchKey"] == step["dispatchKey"], reply
        if reply["error"]:
            errors.append(reply["error"])
            assert reply["result"] is None and reply["outputs"] is None, reply
        else:
            assert reply["result"] == {"proceed": True}, reply
            assert reply["outputs"] == {"doubled": (seed + 1) * 2, "runtime": "go"}, reply
    assert errors == (["requested first-attempt failure"] if fail_first else []), errors
    return {"workflowId": workflow_id, "data": data, "goTaskIds": [step["taskId"] for step in activities]}


def main():
    wait_for(
        lambda: request("definitions"),
        lambda entries: any(entry["hubId"] == "go-experiment" and entry["definitionId"] == "mixed-double"
                            for entry in entries),
        "mixed workflow registration",
    )
    results = [verify(20, False), verify(10, True)]
    report = Path(os.getenv("WFC_MIXED_VERIFY_RESULTS", "artifacts/go-worker/mixed-results.json"))
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps(results, indent=2) + "\n")
    print("Verified both mixed workflows, including a durable Go activity retry")


if __name__ == "__main__":
    main()

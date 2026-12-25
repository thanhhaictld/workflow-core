"""Submit via private management API; verify results persisted by Go via public gRPC."""
import json
import os
import time
import urllib.request
import uuid
from pathlib import Path

token = next(x.split("=", 1)[1] for x in Path("scaling/observability/.env.example").read_text().splitlines() if x.startswith("WFC_HUB_AUTH_TOKEN="))
base = "http://127.0.0.1:5110/api/hub"
def request(path, body=None):
    req = urllib.request.Request(base + path, data=None if body is None else json.dumps(body).encode(), headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)
deadline = time.monotonic() + 60
while True:
    try:
        first = request("/tasks", {"hubId":"go-experiment","taskType":"double","version":1,"payload":{"value":1},"idempotencyKey":str(uuid.uuid4())})
        break
    except (OSError, ValueError):
        if time.monotonic() >= deadline: raise
        time.sleep(1)
ids = {first["taskId"]: 1}
for i in range(2, 17):
    r = request("/tasks", {"hubId":"go-experiment","taskType":"double","version":1,"payload":{"value":i},"idempotencyKey":str(uuid.uuid4())})
    ids[r["taskId"]] = i
results = {}
deadline = time.monotonic() + 180
while len(results) < len(ids) and time.monotonic() < deadline:
    for task_id, i in ids.items():
        if task_id in results: continue
        r = request("/tasks/"+task_id)
        if r["state"] == "Dead": raise AssertionError(r)
        if r["state"] == "Complete":
            assert r["result"] == {"value": 2*i, "runtime": "go"}, r
            assert r["attempts"] == 1, r
            results[task_id] = r
    time.sleep(.5)
assert len(results) == len(ids), (len(results),len(ids))
out = Path("artifacts/go-worker/results.json")
out.parent.mkdir(parents=True,exist_ok=True)
out.write_text(json.dumps({"completed":len(results),"tasks":list(results.values())},indent=2))
print(f"Verified {len(results)} durable Go activity results")

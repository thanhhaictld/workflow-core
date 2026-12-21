"""Exercise Go renewal, matching-owner failover and stale-epoch rejection in a disposable lab."""

import argparse
import json
import subprocess
import time
import urllib.error
import uuid
from pathlib import Path

from verify_mixed import request, wait_for

LAB_KEY = "disposable-portable-lab-east-key-01"


def docker(*args):
    return subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30).stdout.strip()


def verify(project, binary):
    certs = Path("artifacts/connectivity-certs", project).resolve()
    pg = f"{project}-postgres-1"
    containers = []
    activity_type = f"affinity-double-{uuid.uuid4().hex}"

    def start(role, region=None, delay=None):
        name = f"{project}-{role}"
        env = {
            "WFC_GO_TEST_ACTIVITY_TYPE": activity_type,
            "WFC_GO_ADDRESS": "worker-lb:443", "WFC_GO_TOKEN": "lab-worker-only-token-not-for-production-01",
            "WFC_GO_CA": "/lab/ca.crt", "WFC_GO_CERT": "/lab/client.crt", "WFC_GO_KEY": "/lab/client.key",
        }
        if region:
            env.update(WFC_PROCESSOR_REGION=region, WFC_PROCESSOR_TOPOLOGY_KEY=LAB_KEY)
        if delay:
            env["WFC_GO_TEST_ACTIVITY_DELAY"] = delay
        mounts = [item for name in ("ca.crt", "client.crt", "client.key")
                  for item in ("-v", f"{certs / name}:/lab/{name}:ro")]
        variables = [item for key, value in env.items() for item in ("-e", f"{key}={value}")]
        docker("run", "-d", "--name", name, "--network", f"{project}_workers",
               "-v", f"{binary}:/worker:ro", *mounts, *variables, "alpine:3.22", "/worker")
        containers.append(name)
        return name

    def state():
        return json.loads(docker("exec", pg, "psql", "-XAt", "-U", "workflow", "-d", "workflow", "-c", f"""
            SELECT json_build_object('state',t.state,'epoch',t.epoch,'owner',t.owner,
              'leaseUntil',t.lease_until,'region',t.affinity_lease_region,'ownerUrl',o.owner_url)
            FROM wfc_scale.hub_task t LEFT JOIN wfc_scale.hub_matching_partition_owner o
              ON o.hub_id=t.hub_id AND o.matching_partition=t.partition_id%4 WHERE t.id='{task_id}'
        """))

    try:
        unverified = start("go-unverified")
        wait_for(lambda: docker("logs", unverified), lambda logs: "attached" in logs, "unverified worker")
        task_id = str(uuid.UUID(request("affinity-tasks", {
            "hubId": "go-experiment", "taskType": activity_type, "version": 1, "payload": {"value": 21},
            "affinity": {"requiredRegion": "east"}, "idempotencyKey": str(uuid.uuid4()),
        })["taskId"]))
        # Let the ineligible worker offer grants to every partition.
        time.sleep(6)
        assert state()["epoch"] == 0, state()
        slow = start("go-renewing", "east", "2m")
        lease = wait_for(state, lambda row: row["epoch"] == 1, "eligible lease")
        assert lease["region"] == "east", lease
        renewed = wait_for(state, lambda row: row["leaseUntil"] > lease["leaseUntil"], "renewed lease", timeout=20)
        victim = {"http://hub:5100": f"{project}-hub-1",
                  "http://hub-2:5100": f"{project}-hub-2-1"}[renewed["ownerUrl"]]
        docker("kill", slow)
        docker("kill", victim)
        try:
            successor = start("go-successor", "east")
            final = wait_for(state, lambda row: row["epoch"] == 2 and row["state"] == 2,
                             "eligible successor after owner failover", timeout=100)
            completed = request(f"tasks/{task_id}")
            assert completed["result"] == {"value": 42, "runtime": "go"}, completed
            assert final["region"] == "east" and final["ownerUrl"] != renewed["ownerUrl"], final
            for operation in ("heartbeat", "complete"):
                try:
                    request(f"tasks/{task_id}/{operation}", {
                        "workerId": lease["owner"], "epoch": 1, "result": {"value": -1},
                    })
                except urllib.error.HTTPError as exc:
                    assert exc.code == 409, exc
                else:
                    raise AssertionError(f"stale {operation} was accepted")
            wait_for(lambda: docker("logs", successor), lambda logs: f"completed {task_id} epoch=2" in logs,
                     "successor completion acknowledgement")
            evidence = {"taskId": task_id, "lease": lease, "renewed": renewed, "final": final, "result": completed}
            Path("artifacts/go-worker/affinity-results.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
            print(f"Verified renewal, affinity, matching-owner failover and stale fencing for {task_id}")
        finally:
            docker("start", victim)
    finally:
        for name in containers:
            log = docker("logs", name)
            Path("artifacts/go-worker", f"{name}.log").write_text(log, encoding="utf-8")
            subprocess.run(["docker", "rm", "-f", name], check=True, timeout=30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    verify(args.project, args.binary.resolve())

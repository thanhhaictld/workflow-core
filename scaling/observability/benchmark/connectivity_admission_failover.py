"""Kill the exact connectivity Hub after remote admission commits, before delivery."""
import argparse
import json
import re
import subprocess
import time
import urllib.request
import urllib.error
import uuid
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument("--project",required=True)
p.add_argument("--env-file",required=True)
p.add_argument("--output",required=True)
p.add_argument("--stop-mode",choices=["crash","graceful"],default="crash")
a=p.parse_args()
assert re.fullmatch(r"wfc-connectivity-fault-[a-z0-9-]+",a.project)
out=Path(a.output);out.parent.mkdir(parents=True,exist_ok=True)
run_id="connectivity-fault-"+uuid.uuid4().hex
token=next(x.split("=",1)[1].strip() for x in Path(a.env_file).read_text().splitlines() if x.startswith("WFC_HUB_AUTH_TOKEN="))
evidence={"runId":run_id,"stopMode":a.stop_mode,"submitted":[]}
def save():
    out.write_text(json.dumps(evidence,indent=2)+"\n")
def docker(*args):
    return subprocess.run(["docker",*args],check=True,capture_output=True,text=True,timeout=65).stdout.strip()
def ids(service):
    return docker("ps","-q","--filter",f"label=com.docker.compose.project={a.project}","--filter",f"label=com.docker.compose.service={service}").splitlines()
def inspect(cid):
    return json.loads(docker("inspect",cid))[0]
pg,=ids("postgres")
hubs=ids("hub")+ids("hub-2")
assert len(hubs)==2 and len(ids("processor"))==16
def sql(query):
    return json.loads(docker("exec",pg,"psql","-X","-U","workflow","-d","workflow","-At","-v","ON_ERROR_STOP=1","-c",query))
def http(path,body=None):
    req=urllib.request.Request("http://127.0.0.1:5110"+path,data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
    try:
        with urllib.request.urlopen(req,timeout=10) as r:
            raw=r.read();return r.status,json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:return e.code,None
def eventually(fn,seconds):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        try:
            if result:=fn():return result
        except (urllib.error.URLError,TimeoutError,json.JSONDecodeError):pass
        time.sleep(.5)
    raise AssertionError("Recovery timed out")
def submit(i):
    body={"hubId":"policy-benchmark","definitionId":"policy-unordered","version":1,"runId":run_id,
        "idempotencyKey":f"{run_id}:{i}","input":{"resourceId":f"account-{i%8}"}}
    def attempt():
        code,result=http("/api/hub/workflows",body)
        return result["workflowId"] if code==202 else None
    evidence["submitted"].append(eventually(attempt,45));save()
def state(task):
    return sql(f"""SELECT json_build_object('task',t.id,'state',t.state,'epoch',t.epoch,'owner',t.owner,
        'lastOwner',t.last_owner,'live',t.lease_until>clock_timestamp(),'workflow',w.id,'workflowState',w.state,
        'matchingOwner',o.owner_id,'type',t.task_type)
        FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
        JOIN wfc_scale.hub_matching_partition_config c ON c.hub_id=w.hub_id
        LEFT JOIN wfc_scale.hub_matching_partition_owner o ON o.hub_id=w.hub_id AND o.matching_partition=t.partition_id%c.partition_count
        WHERE t.id='{task}' AND w.run_id='{run_id}'""")
marker=re.compile(r"CONNECTIVITY_FAULT_AFTER_ADMIT ([0-9a-f-]{36}) (\d+) (\S+)")
def find():
    for cid in hubs:
        for match in marker.finditer(docker("logs",cid)):
            task=str(uuid.UUID(match[1]))
            try:row=state(task)
            except json.JSONDecodeError:continue
            if row["state"]==1 and row["live"] and row["epoch"]==int(match[2]) and row["matchingOwner"]==match[3]:
                return cid,task,row
    return None
try:
    found=None
    for i in range(24):
        submit(i)
        until=time.monotonic()+2
        while time.monotonic()<until:
            if found:=find():break
            time.sleep(.25)
        if found:break
    assert found,"No real remote admission reached the fault window"
    victim,task,before=found
    evidence.update(victim=victim,before=before)
    save()
    # The gateway crashes, not the remote matching owner.
    # Direct SIGKILL is mandatory: zero-grace docker stop can still run
    # SIGTERM handlers before killing the process.
    incarnation=inspect(victim)["State"]
    assert incarnation["Running"],"Victim stopped before fault injection"
    evidence["victimStartedAt"]=incarnation["StartedAt"]
    evidence["injectedSignal"]="SIGKILL" if a.stop_mode=="crash" else "SIGTERM"
    save()
    start=time.monotonic()
    if a.stop_mode=="crash":
        docker("kill","--signal","SIGKILL",victim)
    else:
        docker("stop","--signal","SIGTERM","--time","45",victim)
    stopped=inspect(victim)["State"]
    assert not stopped["Running"]
    evidence["victimExitCode"]=stopped["ExitCode"]
    evidence["stopSeconds"]=round(time.monotonic()-start,3)
    assert stopped["ExitCode"]==(137 if a.stop_mode=="crash" else 0),stopped
    logs=docker("logs","--since",incarnation["StartedAt"],victim)
    evidence["shutdownLogObserved"]="Application is shutting down..." in logs
    evidence["gracefulCleanupObserved"]="MATCHING_GRACEFUL_RELEASE" in logs
    save()
    if a.stop_mode=="crash":
        assert not evidence["shutdownLogObserved"],"SIGKILL victim unexpectedly entered shutdown"
    assert evidence["gracefulCleanupObserved"]==(a.stop_mode=="graceful"),"Expected lifecycle-specific matching cleanup"
    assert all(inspect(h)["State"]["Running"] for h in hubs if h!=victim)
    for i in range(len(evidence["submitted"]),len(evidence["submitted"])+8):submit(i)
    def recovered():
        row=state(task)
        return row if row["state"]==2 and row["workflowState"]==2 and row["epoch"]>before["epoch"] else None
    after=eventually(recovered,180)
    evidence.update(after=after,recoverySeconds=round(time.monotonic()-start,3))
    assert after["lastOwner"]!=before["owner"]
    code,_=http(f"/api/hub/tasks/{task}/heartbeat",{"workerId":before["owner"],"epoch":before["epoch"]})
    assert code==409
    expected=len(evidence["submitted"])
    def completed():
        code,s=http(f"/api/hub/runs/{run_id}/summary")
        return s if code==200 and s["total"]==s["completed"]==expected and s["failed"]==0 else None
    evidence["survivorSummary"]=eventually(completed,180)
    assert not inspect(victim)["State"]["Running"]
    save()
    docker("start",victim)
    submit(len(evidence["submitted"]))
    expected=len(evidence["submitted"])
    evidence["summary"]=eventually(completed,180)
    audit=sql(f"""SELECT json_build_object('workflows',count(*),
      'completed',count(*) FILTER(WHERE w.state=2 AND w.native_status='Complete'),
      'badHistory',count(*) FILTER(WHERE
      (SELECT count(*) FROM wfc_scale.hub_workflow_event e WHERE e.workflow_id=w.id AND e.event_type='WorkflowCompleted')<>1 OR
      (SELECT count(*) FROM wfc_scale.hub_workflow_event e WHERE e.workflow_id=w.id AND e.event_type='ActivityResultReceived')<>1),
      'badInbox',count(*) FILTER(WHERE (SELECT count(*) FROM wfc_scale.hub_native_inbox i WHERE i.workflow_id=w.id AND i.kind='Activity' AND i.consumed)<>1),
      'activeTasks',count(*) FILTER(WHERE EXISTS(SELECT 1 FROM wfc_scale.hub_task t WHERE t.workflow_id=w.id AND t.state IN(0,1))))
      FROM wfc_scale.hub_workflow w WHERE w.run_id='{run_id}'""")
    assert audit["workflows"]==audit["completed"]==expected and audit["badHistory"]==audit["badInbox"]==audit["activeTasks"]==0,audit
    evidence.update(audit=audit,staleHeartbeatRejected=True,passed=True)
finally:
    save()
    print(json.dumps(evidence,indent=2))

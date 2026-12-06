"""Read-only checks of the actual externally isolated golden deployment."""
import argparse
import json
import ssl
import subprocess
import urllib.request
import urllib.error
from pathlib import Path

p=argparse.ArgumentParser()
p.add_argument("--project",required=True)
p.add_argument("--output",required=True)
p.add_argument("--port",type=int,default=5443)
p.add_argument("--processors",type=int,choices=[4,16],default=16)
a=p.parse_args()
def docker(*args,check=True):
    return subprocess.run(["docker",*args],check=check,capture_output=True,text=True,timeout=20)
def ids(service):
    return docker("ps","-q","--filter",f"label=com.docker.compose.project={a.project}",
                  "--filter",f"label=com.docker.compose.service={service}").stdout.splitlines()
def inspect(cid):
    return json.loads(docker("inspect",cid).stdout)[0]
workers=ids("processor")
hubs=ids("hub")+ids("hub-2")
assert len(workers)==a.processors and len(hubs)==2,(len(workers),len(hubs))
net=f"{a.project}_workers"
for worker in workers:
    obj=inspect(worker)
    assert set(obj["NetworkSettings"]["Networks"])=={net},obj["NetworkSettings"]["Networks"]
    assert "WFC_HUB_URL=https://worker-lb:443" in obj["Config"]["Env"]
    assert "WFC_HUB_PUSH_TRUSTED_OWNERS=" in obj["Config"]["Env"]
    for setting in ("WORKFLOW_WORKERS=8","ACTIVITY_WORKERS=8","WFC_HUB_TRANSPORT=grpc",
                    "WFC_HUB_CONNECTIVITY_MODE=distributed","WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true",
                    "WFC_HUB_MATCHING_PARTITIONS=4"):
        assert setting in obj["Config"]["Env"],(worker,setting)
    assert not any(v.startswith("WFC_PG=") for v in obj["Config"]["Env"])
for hub in hubs:
    obj=inspect(hub)
    assert net not in obj["NetworkSettings"]["Networks"]
    ip=next(iter(obj["NetworkSettings"]["Networks"].values()))["IPAddress"]
    for port in (5100,5101,5102,5103):
        result=docker("exec",workers[0],"timeout","2","bash","-c",f"echo >/dev/tcp/{ip}/{port}",check=False)
        assert result.returncode!=0,("private Hub reachable",ip,port)
assert docker("exec",workers[0],"getent","hosts","hub",check=False).returncode!=0
certs=Path("artifacts/connectivity-certs")/a.project
root=certs/"ca.crt"
ctx=ssl.create_default_context(cafile=str(root))
ctx.load_cert_chain(str(certs/"client.crt"),str(certs/"client.key"))
base=f"https://localhost:{a.port}"
def request(path,context=ctx,token="lab-worker-only-token-not-for-production-01",body=None):
    req=urllib.request.Request(base+path,data=body,headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
    try:
        with urllib.request.urlopen(req,context=context,timeout=10) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code
# Valid certificate + public worker token can reach a worker route.
# Deliberately invalid UUID resource returns 404 via the allowed endpoint.
assert request("/api/hub/workflows/00000000-0000-0000-0000-000000000000/native-runtime")==404
assert request("/api/hub/workflows/00000000-0000-0000-0000-000000000000/native-runtime",token="invalid")==401
assert request("/api/hub/definitions")==404
assert request("/api/hub/workflows",body=b"{}")==404
assert request("/workflow.worker.v1.MatchingPeer/Invoke",body=b"")==404
for name,context in [("no client certificate",ssl.create_default_context(cafile=str(root))),
                     ("untrusted server CA",ssl.create_default_context())]:
    try:
        request("/api/hub/workflows/00000000-0000-0000-0000-000000000000/native-runtime",context=context)
    except (ssl.SSLError,urllib.error.URLError,ConnectionError):
        pass
    else:
        raise AssertionError(name+" was accepted")
out=Path(a.output);out.parent.mkdir(parents=True,exist_ok=True)
out.write_text(json.dumps({"processors":len(workers),"hubs":len(hubs),"publicEndpoint":"https://worker-lb:443",
    "workerNetworkOnly":True,"privateHubTcpBlocked":True,"privateDnsBlocked":True,
    "mtlsRequired":True,"untrustedCaRejected":True,"adminAndPeerRoutesBlocked":True,"invalidTokenRejected":True},indent=2)+"\n")
print(out.read_text())

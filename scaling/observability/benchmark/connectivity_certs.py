"""Generate disposable lab PKI; never commit or upload these credentials."""
import os
import subprocess
import sys
from pathlib import Path

root=Path(sys.argv[1])
server=root/"server"
client=root/"client"
if all(p.exists() for p in [server/"server.pfx",server/"ca.crt",client/"client.pfx",client/"ca.crt"]):
    sys.exit(0)
for p in (root,server,client):p.mkdir(parents=True,exist_ok=True)
def run(*args):
    subprocess.run(["openssl",*map(str,args)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
run("req","-x509","-newkey","rsa:2048","-nodes","-days","30","-subj","/CN=Workflow Connectivity Lab CA",
    "-addext","basicConstraints=critical,CA:TRUE","-addext","keyUsage=critical,keyCertSign,cRLSign",
    "-keyout",root/"ca.key","-out",root/"ca.crt")
for name,folder,ext in [
    ("server",server,"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:worker-lb,DNS:localhost,IP:127.0.0.1\n"),
    ("client",client,"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n")]:
    key=root/(name+".key")
    csr=root/(name+".csr")
    crt=root/(name+".crt")
    config=root/(name+".ext")
    config.write_text(ext)
    run("req","-newkey","rsa:2048","-nodes","-subj","/CN="+name,"-keyout",key,"-out",csr)
    run("x509","-req","-in",csr,"-CA",root/"ca.crt","-CAkey",root/"ca.key","-CAcreateserial","-days","30","-extfile",config,"-out",crt)
    run("pkcs12","-export","-inkey",key,"-in",crt,"-certfile",root/"ca.crt","-out",folder/(name+".pfx"),"-passout","pass:workflow-lab")
    (folder/"ca.crt").write_bytes((root/"ca.crt").read_bytes())
    os.chmod(folder/(name+".pfx"),0o644)
    os.chmod(folder/"ca.crt",0o644)

"""Generate disposable lab PKI and stage least-privilege Go PEM files."""
import os
import subprocess
import sys
from pathlib import Path

root = Path(sys.argv[1])
server, client, peer, go_client = (root / name for name in ("server", "client", "peer", "go-client"))

def run(*args):
    subprocess.run(["openssl", *map(str, args)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def stage_go_client():
    go_client.mkdir(parents=True, exist_ok=True)
    for source, target in ((root / "ca.crt", go_client / "ca.crt"),
                           (root / "client.crt", go_client / "client.crt"),
                           (root / "client.key", go_client / "client.key")):
        if target.exists():
            os.chmod(target, 0o600)
        target.write_bytes(source.read_bytes())
    run("x509", "-in", go_client / "client.crt", "-noout", "-checkend", "0")
    run("verify", "-CAfile", go_client / "ca.crt", go_client / "client.crt")
    cert_pub = subprocess.check_output(["openssl", "x509", "-in", str(go_client / "client.crt"), "-pubkey", "-noout"])
    key_pub = subprocess.check_output(["openssl", "pkey", "-in", str(go_client / "client.key"), "-pubout"])
    if cert_pub != key_pub:
        raise SystemExit("Go client certificate and key do not match")
    for path in (go_client / "ca.crt", go_client / "client.crt", go_client / "client.key"):
        os.chmod(path, 0o444)

cached = all(path.is_file() for path in (
    server / "server.pfx", server / "ca.crt", client / "client.pfx", client / "ca.crt",
    peer / "peer.pfx", peer / "ca.crt", root / "ca.crt", root / "client.crt", root / "client.key"))
if cached:
    stage_go_client()
    # Also reject expired server/peer material on cached runs.
    for certificate in (root / "ca.crt", root / "server.crt", root / "client.crt", root / "peer.crt"):
        run("x509", "-in", certificate, "-noout", "-checkend", "0")
    run("verify", "-CAfile", root / "ca.crt", root / "server.crt")
    run("verify", "-CAfile", root / "ca.crt", root / "client.crt")
    run("verify", "-CAfile", peer / "ca.crt", root / "peer.crt")
    sys.exit(0)

for folder in (root, server, client, peer):
    folder.mkdir(parents=True, exist_ok=True)
run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj", "/CN=Workflow Connectivity Lab CA",
    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    "-keyout", root / "ca.key", "-out", root / "ca.crt")
for name, folder, ext in (
    ("server", server, "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:worker-lb,DNS:localhost,IP:127.0.0.1\n"),
    ("client", client, "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n"),
):
    key, csr, crt, config = (root / f"{name}.{suffix}" for suffix in ("key", "csr", "crt", "ext"))
    config.write_text(ext)
    run("req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", key, "-out", csr)
    run("x509", "-req", "-in", csr, "-CA", root / "ca.crt", "-CAkey", root / "ca.key", "-CAcreateserial", "-days", "30", "-extfile", config, "-out", crt)
    run("pkcs12", "-export", "-inkey", key, "-in", crt, "-certfile", root / "ca.crt", "-out", folder / f"{name}.pfx", "-passout", "pass:workflow-lab")
    (folder / "ca.crt").write_bytes((root / "ca.crt").read_bytes())
    os.chmod(folder / f"{name}.pfx", 0o644)
    os.chmod(folder / "ca.crt", 0o644)

run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj", "/CN=Workflow Private Peer CA",
    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    "-keyout", root / "peer-ca.key", "-out", peer / "ca.crt")
(root / "peer.ext").write_text("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:hub,DNS:hub-2\n")
run("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=Workflow Lab Peer", "-keyout", root / "peer.key", "-out", root / "peer.csr")
run("x509", "-req", "-in", root / "peer.csr", "-CA", peer / "ca.crt", "-CAkey", root / "peer-ca.key", "-CAcreateserial", "-days", "30", "-extfile", root / "peer.ext", "-out", root / "peer.crt")
run("pkcs12", "-export", "-inkey", root / "peer.key", "-in", root / "peer.crt", "-certfile", peer / "ca.crt", "-out", peer / "peer.pfx", "-passout", "pass:workflow-lab")
os.chmod(peer / "peer.pfx", 0o644)
os.chmod(peer / "ca.crt", 0o644)
stage_go_client()

# Distributed worker connectivity and mTLS

[![Golden distributed gRPC topology](../../assets/architecture/golden-topology.svg)](../../assets/architecture/golden-topology.svg)

## One public worker endpoint

Each worker opens a reusable logical gRPC channel with two bidirectional RPCs, sharing a session and capacity ledger. Control sends credits and receives topology/assignments; execution loads snapshots and exchanges completion/native commit requests and correlated ACKs. Neither stream needs private Hub DNS. Failure of either stream retires the logical session; uncertainty is reconciled using durable grant/lease identity.

The connectivity module runs in each Hub. Local matching is in process; remote grants use bidirectional peer gRPC streams on shared channels. A logical owner session accepts ordered grant batches and returns each completed grant independently, while candidate admission can still batch SQL. A gateway falls back to the unary RPC when an older owner does not support the stream. Logical owner sessions do not create a separate physical peer connection for every worker. Owner topology is cached by the gateway; opaque identities preserve fencing/recovery. This is not a central gateway leader or message broker.

## Network and port boundary

| Endpoint | Purpose |
| --- | --- |
| `https://worker-lb:443` / host `https://localhost:5443` | Worker ingress, L4 TLS passthrough |
| Hub 5102 | Worker mTLS listener plus worker bearer |
| Hub 5103 | Private peer mTLS, separate CA and token |
| Hub 5100 / host LB 5110 | Private management REST |
| Hub 5101 | Private owner-directed h2c comparison listener |
| PostgreSQL 5432 | Private database |

The Compose overlay puts processors on the workers network only. HAProxy bridges the networks for worker ingress; OTLP collector is the explicit telemetry exception. The worker listener allowlists worker methods; management and peer APIs are blocked. REST heartbeat, recovery, definition/activity registration and failure reporting remain at the same HTTPS endpoint.

## Configure an external processor

The lab launcher automatically provisions certificates and configuration. For a separately deployed processor, provide these settings using your own endpoint and managed secrets:

```yaml
WFC_HUB_URL: https://workers.example.com
WFC_HUB_TRANSPORT: grpc
WFC_HUB_CONNECTIVITY_MODE: distributed
WFC_HUB_PUSH_ENABLED: "true"
WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION: "true"
WFC_HUB_MATCHING_PARTITIONS: "4"
WORKFLOW_WORKERS: "8"
ACTIVITY_WORKERS: "8"
WFC_HUB_ALLOW_INSECURE_HTTP: "false"
WFC_HUB_PUSH_TRUSTED_OWNERS: ""
WFC_HUB_AUTH_TOKEN: "<worker bearer from secret manager>"
WFC_HUB_WORKER_CA: /secure/ca.crt
WFC_HUB_WORKER_CERT: /secure/client.pfx
WFC_HUB_WORKER_CERT_PASSWORD: "<from secret manager>"
```

The hostname is illustrative; the repository does not provision public DNS or a production PKI. Server certificate hostname and CA must validate. Both RPCs must attach to the same Hub session; the lab uses L4 passthrough and a shared connection. Do not assume arbitrary L7 proxy routing or multiple physical connections preserve this affinity.

## Production gaps

The disposable lab uses a shared worker credential, shared peer certificate and fixed test tokens. It does not enforce production per-worker identity, namespace-level authorization, revocation or automatic certificate rotation. Use independent credentials, scoped authorization, managed secrets, HA ingress and certificate lifecycle controls before exposing production. The one HAProxy container and PostgreSQL primary are not HA services.

[Golden overlay](../../../deploy/observability/compose.connectivity.yaml) · [Implementation details](../../runtime/distributed-connectivity-experiment.md) · [Recovery tests](../operations/failover.md)

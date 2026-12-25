# Dual gRPC stream transport experiment

Based on experiment/native-direct-continuation at 0a6e5b9ec36d3b0d1ce76432b9b6c7fab9d18f9c. This first phase
isolates the worker transport, NOT distributed gateway routing.

```sh
make ups-16 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true WFC_HUB_TRANSPORT=grpc
make obs-test-light WFC_HUB_TRANSPORT=grpc WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true
make obs-test WFC_HUB_TRANSPORT=grpc WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true
```

Control: SSE baseline by default (WFC_HUB_TRANSPORT=sse). In grpc mode each
relevant owner endpoint has one reusable GrpcChannel with two duplex RPCs:
Control (registration, grants, assignments) and Execution (native runtime
load, activity completion, native commit, correlated replies).
Both streams bind to the same existing Hub session; failure of either closes
the session. The processor keeps its existing global reservation ledger
and uncertain grant reconciliation. Native mutations call the exact same
handler methods as REST. On uncertain execution outcome use existing fenced
REST retry, never re-execute the activity body. Heartbeats, topology,
registration of definitions, failure reports and recovery remain REST in
phase one. REST fallback is instrumented.

The experiment uses a dedicated h2c HTTP/2 port 5101 on the existing trusted
owner host inside the lab network. Existing HTTP/1.1 listener stays on 5100.
Do not expose this cleartext port to untrusted networks. TLS/mTLS, proxy
routing and one session per processor rather than per owner are separate
future experiments. No additional broker or database changes. Payloads
are existing JSON contracts wrapped in Protobuf frames so this is not yet
a native Protobuf serialization benchmark. Bounded 32 client outstanding
operations and 16 server worker slots per session. These are experiment
defaults, not tuned performance settings.

CI compares both transports with the same golden stack and verifies actual
gRPC assignments/operations with the existing durable workflow audit.
The standard runtime Grafana dashboard includes gRPC streams, assignments,
operations and REST fallbacks. No throughput claims until CI and repeated
16k measurements are available.

The transport smoke requires successful runtime, complete and commit messages,
active control and execution streams, assignments, and at least one direct
continuation returned over gRPC. The two existing direct continuation crash
scenarios run in gRPC mode and require a matching transport-specific witness
for the target task. Normal fault hooks are disabled. Control receive idle
timeout is 12 s and stream writes are bounded to 5 s.

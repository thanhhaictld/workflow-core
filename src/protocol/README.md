# Hub SDK Protocol v1

This directory is the canonical source for both Hub worker SDKs. The .NET Hub
Gateway compiles `worker.proto` from here, and Go bindings are generated from
the same file. The portable JSON fixture is consumed by the Go and .NET
conformance tests.

## Public transport

Workers connect to the Hub's public mTLS endpoint. `WorkerTransport.Control`
and `WorkerTransport.Execution` are bidirectional worker streams; REST over
HTTPS carries registrations and durable task operations. Stream delivery is a
readiness/lease transport. PostgreSQL remains authoritative for task state,
lease ownership, retry, history, and fencing.

`MatchingPeer.Invoke` and `MatchingPeer.Admit` are internal Hub-to-Hub RPCs.
They are not worker SDK surfaces and must remain on the trusted peer boundary.
Worker SDKs must not call them or depend on peer-only credentials.

## Protobuf and JSON conventions

The Protobuf `Frame` envelope keeps the existing field numbers and meanings:
`kind=1`, `correlation=2`, `resource_id=3`, `payload=4`, and `status=5`.
`payload` contains UTF-8 JSON bytes. The current envelope intentionally keeps
business payloads in JSON; it does not embed CLR names or Go type names.

Application JSON object keys are case-sensitive and preserve spelling.
Timestamps in application data remain strings unless a contract declares a
timestamp. Integers must retain exact JSON integer precision; consumers that
cannot represent a value in their native number type must use an exact integer
representation. Fractions use IEEE-754 binary64 unless a domain contract says
otherwise. Use explicit domain strings or typed application fields when
fractional precision matters.

The reserved `__hubContext` member is transport context for external activity
identity and pointer metadata. Activity handlers may read it but should not
rewrite it. A successful reply contains the dispatch key, named JSON outputs,
a result object such as `{"proceed":true}`, and `error: null`. A business
failure carries the same dispatch key and a nonempty error, with null outputs
and result. Transport errors leave work unacknowledged; they do not become
business failures.

The portable activity contract uses versioned registration metadata with
ordered named input/output fields. A changed field shape or partition count
requires a new activity version. Same-version registration changes must remain
backward compatible. Hub retries remain at least once; downstream side effects
need idempotency or reconciliation.

## Native workflow decisions

Native workflow workers exchange a JSON snapshot, revision, and durable inbox.
A decision supplies the next snapshot and atomic effects: consumed inbox IDs,
activity dispatches, timers, subscriptions, status, and history. The worker
adds the expected revision and lease fence to a commit. The Hub commits state,
effects, inbox consumption, and history transactionally. A retry of an
uncertain transport commit must replay the frozen request; it must not rerun
side effects using a new key.

Workflow snapshots are versioned by Hub, definition ID, and definition
version. Each processor owns its workflow representation. The current Go
sequence runtime is a narrow demonstration, not a cross-language workflow
interpreter. The .NET SDK continues to own CLR workflow builders and mappings.

## Portable fixture

`portable-contract.json` covers case-distinct keys, an unsigned 64-bit maximum,
an integer larger than 2^53, an opaque `$type` application key, a timestamp
string, and an external activity input/output. Both language tests assert the
same literal values. The fixture does not claim every JSON number can be
round-tripped through all native types; it demonstrates required behavior for
these selected contracts.

## Compatibility

Protocol v1 is wire compatible with the prior worker proto source: service names, method names, field numbers, JSON envelope bytes, and lease semantics are preserved. Keep the old Hub peer RPC and public worker transport boundaries distinct. Regenerate Go bindings with `sdk/go/generate.sh`; .NET builds compile this canonical proto through `Grpc.Tools`.


# State and data integrity

The native Hub durably fences workflow commits using task lease identity/epoch and expected workflow revision. PostgreSQL is the authoritative store; the processor owns executable workflow code. These mechanisms prevent stale durable commits, not unauthorized access or duplicate external effects.

Application responsibilities:

- Validate inputs and events against the intended contract and authorized workflow.
- Keep stable business idempotency keys; record and reconcile external effects.
- Preserve compatible workflow data types, mappings and activity versions for unfinished instances.
- Avoid secrets in snapshots, event payloads, logs and traces. Configure encryption at rest, secure transport, retention and backups appropriate to the data.
- Test stale lease rejection, duplicate events, recovery after a lost response and restoration from backups.

Do not interpret a successful lease as cryptographic authentication or assume application-level encryption is shipped. See [workflow state internals](../architecture/state.md), [authorization](authorization.md) and the [native Hub persistence contract](../../runtime/hub-native-fluent-runtime.md).

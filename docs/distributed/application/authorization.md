# Authentication and authorization

Separate the management caller, processor, Hub peer and database trust boundaries. In the golden gRPC lab processors use mTLS plus a worker bearer credential; private management and peer endpoints are separate. See [connectivity](../architecture/connectivity.md) for the actual lab configuration.

!!! warning "Production responsibility"
    The golden lab uses shared credentials. It does not provide production per-worker identity, tenant-scoped authorization, revocation or automated certificate rotation.

For production, enforce these controls in the application and infrastructure:

- Authenticate callers and check tenant/workflow ownership before start, event, status or cancellation operations.
- Authorize human decisions and operator operations separately; record the authenticated actor.
- Issue scoped, rotating processor credentials; restrict network access and downstream permissions.
- Keep PostgreSQL private to the Hub; do not grant processors database credentials.
- Reject unauthorized namespaces, oversized inputs and cross-tenant idempotency collisions.

On the tested SSE path, [processor affinity](../architecture/processor-affinity.md) authenticates configured topology separately from the shared Hub token; this is not tenant authorization or proof of physical location.

See [state and data integrity](integrity.md) before deploying real customer data.

# Go remote worker experiment

Base: distributed connectivity gRPC lab. This is a feasibility probe, not a production SDK.

The Go process generates stubs from the Hub's existing worker.proto, registers one portable standalone activity over public HTTPS, attaches both gRPC streams to the same connection, consumes topology and offers a single fenced credit. It renews each assigned lease once over HTTPS and completes via the execution stream. It has no PostgreSQL access or workflow slots. The existing .NET processors remain running in the golden lab.

CI submits 16 standalone tasks through the private management API and checks persisted result values and single attempts. It also runs the existing .NET workload independently. The worker deliberately exits on uncertain assignment or stream loss rather than reuse a potentially live credit; completion transport failures retry the frozen result via REST within the original lease deadline.

Not implemented: general activity registry, long-running heartbeat loop, reconnect/uncertain grant reconciliation, typed CLR activity adapter, Go workflow definitions, native fast-path offers, tenant-level auth, performance comparison. The generated Go stubs and go.sum are generated in CI, not checked in yet.

See the Go remote worker experiment Actions workflow. Lab credentials and disposable certificates are not production credentials.

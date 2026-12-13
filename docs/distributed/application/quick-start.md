# Quick start with Docker Compose

Choose the runtime before installing anything. The distributed lab uses .NET 10 code-first processors and a shared PostgreSQL database; the embedded engine uses an in-process host. They are not interchangeable.

!!! important "Golden gRPC lab"
    The validated golden launcher lives on `experiment/distributed-connectivity`, not the documentation publishing branch. Master/SSE has its own [affinity lab](../tutorials/processor-affinity.md).

Install Git, Docker with Compose v2, GNU Make, PowerShell 7, Python 3 and OpenSSL. Install the .NET 10 SDK for local processor development.

```bash
git clone https://github.com/thanhhaictld/workflow-core.git
cd workflow-core
git fetch origin
git switch experiment/distributed-connectivity
make obs-setup
# Review lab credentials in scaling/observability/.env.
make ups-4
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-test-light OBS_PROCESSOR_COUNT=4
```

The launcher uses Docker Compose and provisions two Hubs, four processors, PostgreSQL and telemetry. Keep the generated lab certificates and credentials private. This is not a production deployment.

The checkpoint is a successful 100-workflow durable audit. Continue with [your first workflow](../tutorials/day-1-first-workflow.md) to submit and inspect an individual run. See [deployment](../operations/deployment.md) for endpoints, logs and cleanup. For in-process workflows, follow the [embedded quick start](../../getting-started.md) instead.

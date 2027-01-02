# Quick start with Docker Compose

The source lab runs the distributed Hub and remote .NET processors with a shared PostgreSQL database. Processors connect to the Hub and do not need database credentials.

!!! important "Golden gRPC lab"
    The development launcher uses local builds. For the versioned preview images, see the [preview Compose bundle](../../../deploy/preview/README.md).

Install Git, Docker with Compose v2, GNU Make, PowerShell 7, Python 3 and OpenSSL. Install the .NET 10 SDK for local processor development.

```bash
git clone --branch master --single-branch https://github.com/thanhhaictld/outpost-oss.git
cd outpost-oss
make obs-setup
# Review lab credentials in deploy/observability/.env.
make ups-4
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-test-light OBS_PROCESSOR_COUNT=4
```

The launcher uses Docker Compose and provisions two Hubs, four processors, PostgreSQL and telemetry. Keep the generated lab certificates and credentials private. This is not a production deployment.

The checkpoint is a successful 100-workflow durable audit. Continue with [your first workflow](../tutorials/day-1-first-workflow.md) to submit and inspect an individual run. See [deployment](../operations/deployment.md) for endpoints, logs and cleanup.

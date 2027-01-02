# Distributed samples

- `onboarding/dotnet/` contains the .NET Hub provisioner and its workflow definitions, including the v4 timer example.
- `offboarding/dotnet/` and `offboarding/go/` contain .NET and Go processors for the same distributed example. Do not run both processors against one Hub at the same time.
- `multi-language/` demonstrates a .NET workflow calling an activity implemented by a Go processor.

See the [distributed samples guide](../docs/distributed/samples.md) for runtime boundaries and the [source development quick start](../docs/distributed/application/quick-start.md) for local setup.

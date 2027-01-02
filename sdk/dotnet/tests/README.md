# .NET SDK tests

This directory is reserved for tests owned by the .NET SDK. The current
repository has no standalone .NET SDK test project here. Runtime protocol and
remote execution coverage remains in
`tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests`.

Add SDK package and public API tests here when they can run independently of
the PostgreSQL runtime suite.

## REST request contracts

The Hub records in `src/runtime/WorkflowCore.Hub` define the REST requests.
When changing a request, update the corresponding SDK model in
`WorkflowCore.Hub.Client.Contracts`. Run the schema comparisons without a database
using `dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests -c Release --filter FullyQualifiedName~HubClientContractTests`.

The planned migration is to export a versioned OpenAPI document from the Hub
gateway, generate the .NET and Go request models from it, and check generated
files for drift in CI before retiring the handwritten copies.

# End-to-end tests

This directory records the ownership boundary for tests that cross repository
components. Current runnable examples are documented under
`samples/onboarding/dotnet/`, `samples/offboarding/`, and
`samples/multi-language/`. No standalone test project is currently defined
here.

Keep a future end-to-end suite separate from Core unit tests and runtime
database integration tests. Run it against an isolated environment and verify
durable outcomes as well as transport behavior.

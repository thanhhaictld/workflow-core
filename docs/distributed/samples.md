# Distributed samples

These examples run through the Hub. Processors contain workflow definitions and activity handlers; the Hub remains the durable coordinator.

| Sample | What it demonstrates |
| --- | --- |
| [Onboarding](../../samples/onboarding/dotnet/) | .NET workflow processor, typed activities, durable delay, retries and timer recovery. |
| [Offboarding .NET processor](../../samples/offboarding/dotnet/) | .NET workflow and activity execution through Hub APIs. |
| [Offboarding Go processor](../../samples/offboarding/go/) | Go SDK worker for the matching distributed definition. Do not run both offboarding processors against one Hub at the same time. |
| [Mixed language](../../samples/multi-language/) | A .NET workflow dispatches work to a Go activity processor. |

The policy workload used by the default golden lab registers its own `policy-unordered` and `policy-partition-routed` definitions. It does not register the onboarding timer workflow. The [Day 1 guide](tutorials/day-1-first-workflow.md) explains both examples and their setup.

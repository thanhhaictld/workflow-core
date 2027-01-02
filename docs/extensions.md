# Workflow Core extensions

The repository keeps standalone, host-independent extension libraries alongside the distributed Hub runtime. These packages provide code and service registrations; they do not add embedded workflow hosting or make the Hub load workflow definitions automatically.

| Extension | Purpose |
| --- | --- |
| [Microsoft.Extensions.AI](../src/core/extensions/WorkflowCore.AI/) | AI client workflow step integration. |
| [Azure AI Foundry](azure-ai-foundry.md) | Azure model, embedding and search integrations. |
| [Users](../src/core/extensions/WorkflowCore.Users/) | User-task data and step functionality without embedded host APIs. |

The current remote processor supports a sequential Activity/Delay slice. An extension's standalone fluent or DSL integration does not imply Hub support for its steps, branches, human-review flow or other constructs. Verify the processor contract before registering extension steps for Hub execution.

# Human / user tasks

The Hub has event publication APIs, but the current remote processor slice does not support a workflow `WaitFor` step or a human-task inbox. Do not build a Hub workflow that depends on a signal resuming a waiting workflow until that processor capability is implemented and verified.

An application can still manage approvals in its own service: persist the approval record, authenticate and authorize reviewers, prevent duplicate decisions, and audit the result. It can call the Hub event API for other compatible consumers, but that API does not make `WaitFor` available in remote workflow definitions.

The standalone [external event reference](../../external-events.md) describes the separate Workflow Core/DSL surface. It is not a Hub processor compatibility claim. The [Hub API reference](../../runtime/api-and-configuration.md) documents the event endpoint and its durable behavior.

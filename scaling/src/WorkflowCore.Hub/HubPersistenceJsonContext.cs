using System.Text.Json;
using System.Text.Json.Serialization;

namespace WorkflowCore.Hub;

// Exact legacy property names and declaration order are intentional: the
// canonical commit bytes are hashed, and SQL consumes named JSON columns.
internal sealed record HistoryRow(int step, Guid task, string? activity, string eventType,
    string pointer, string? parent, string[] scope, int attempt, JsonElement? payload);
internal sealed record SubscriptionRow(string pointer_id, string event_name, string event_key, DateTime as_of);
internal sealed record ScheduledActivityJournal(string executionPointerId, string DispatchKey);
internal sealed record ReceivedActivityJournal(string executionPointerId, string dispatchKey);
internal sealed record ActivityRow(Guid task_id, string task_type, int task_version, string pointer,
    string dispatch, int step, JsonElement payload, DateTime? due, string activity_type, ScheduledActivityJournal journal);
internal sealed record CompactCommitReceipt(int receiptVersion, string? commitHash, long revision, string status);
internal sealed record LegacyCommitReceipt(HubNativeCommit commit, long revision, string status);
internal sealed record StartedJournal(int Version);
internal sealed record CommittedJournal(string Command);
internal sealed record TimerScheduledJournal(Guid timerId, long? delayMilliseconds);
internal sealed record TimerJournal(Guid timerId);
internal sealed record WorkflowPin(string hub, string definition, int version);
internal sealed record LeaseRow(Guid id, string hub, string worker, long epoch, DateTime deadline);
internal sealed record CapabilityRow(string hub, string task_type, int version);
internal sealed record CandidateRow(Guid id, long epoch, string worker, IEnumerable<CapabilityRow> capabilities,
    IEnumerable<WorkflowPin>? pins);

[JsonSourceGenerationOptions(GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(HubNativeCommit))]
[JsonSerializable(typeof(HubNativeStatusChange))]
[JsonSerializable(typeof(HubTransitionRequest))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(IEnumerable<HistoryRow>))]
[JsonSerializable(typeof(IEnumerable<SubscriptionRow>))]
[JsonSerializable(typeof(ScheduledActivityJournal))]
[JsonSerializable(typeof(ReceivedActivityJournal))]
[JsonSerializable(typeof(IEnumerable<ActivityRow>))]
[JsonSerializable(typeof(CompactCommitReceipt))]
[JsonSerializable(typeof(LegacyCommitReceipt))]
[JsonSerializable(typeof(StartedJournal))]
[JsonSerializable(typeof(CommittedJournal))]
[JsonSerializable(typeof(TimerScheduledJournal))]
[JsonSerializable(typeof(TimerJournal))]
[JsonSerializable(typeof(IEnumerable<WorkflowPin>))]
[JsonSerializable(typeof(IEnumerable<LeaseRow>))]
[JsonSerializable(typeof(IEnumerable<CandidateRow>))]
internal partial class HubPersistenceJsonContext : JsonSerializerContext { }

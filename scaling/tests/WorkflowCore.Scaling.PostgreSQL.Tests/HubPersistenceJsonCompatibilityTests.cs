using System.Text.Json;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubPersistenceJsonCompatibilityTests
{
    [Fact]
    public void CommitAndReceiptBytesMatchLegacyReflectionSerializer()
    {
        using var doc = JsonDocument.Parse("{\"z\":1,\"a\":\"<&\",\"n\":null}");
        var payload = doc.RootElement;
        var task = Guid.Parse("ab8128ee-92a1-4f1b-9559-11bfebaa4d5c");
        var timestamp = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        var commit = new HubNativeCommit(1, "worker", 7, 3, task, payload, "Runnable",
            true, timestamp, [1L, 2L], [new("ptr", "event", "key", timestamp)],
            [new("dispatch", "ptr", 1, "activity", 1, payload, timestamp)],
            [new("ActivityScheduled", "ptr", 1, null, ["scope"], 1, payload)],
            ["dispatch"], new("ptr", 1));
        foreach (var request in new[] { commit, commit with { ObsoleteDispatches = ["old"] },
                     commit with { WakeAt = null, ActiveDispatches = null, Timer = null } })
        {
            Assert.Equal(JsonSerializer.Serialize(request),
                JsonSerializer.Serialize(request, HubPersistenceJsonContext.Default.HubNativeCommit));
            Assert.Equal(JsonSerializer.Serialize(new { commit = request, revision = 4L, status = "Runnable" }),
                JsonSerializer.Serialize(new LegacyCommitReceipt(request, 4, "Runnable"),
                    HubPersistenceJsonContext.Default.LegacyCommitReceipt));
        }
        Assert.Equal(JsonSerializer.Serialize(new { receiptVersion = 2, commitHash = "abc", revision = 4L, status = "Runnable" }),
            JsonSerializer.Serialize(new CompactCommitReceipt(2, "abc", 4, "Runnable"),
                HubPersistenceJsonContext.Default.CompactCommitReceipt));
        var transition = new HubTransitionRequest("worker", 7, 3, task, "CompleteWorkflow",
            ProcessorState: payload);
        Assert.Equal(JsonSerializer.Serialize(transition),
            JsonSerializer.Serialize(transition, HubPersistenceJsonContext.Default.HubTransitionRequest));
    }

    [Fact]
    public void CandidateRowsPreserveSqlPropertyNamesAndNullPins()
    {
        var id = Guid.Empty;
        var capabilities = new[] { new { hub = "h", task_type = "a", version = 1 } };
        var expected = JsonSerializer.Serialize(new[] { new { id, epoch = 7L, worker = "w",
            capabilities, pins = (object?)null } });
        var rows = new[] { new CandidateRow(id, 7, "w", [new("h", "a", 1)], null) };
        Assert.Equal(expected, JsonSerializer.Serialize(rows, HubPersistenceJsonContext.Default.IEnumerableCandidateRow));
    }
}

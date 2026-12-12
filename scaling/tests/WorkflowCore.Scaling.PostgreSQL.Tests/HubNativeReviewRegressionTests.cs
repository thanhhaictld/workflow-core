using System.Text.Json;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubNativeReviewRegressionTests
{
    private static string Database => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("Set WFC_TEST_PG to a disposable PostgreSQL database.");
    private static readonly JsonElement Empty = JsonSerializer.SerializeToElement(new { });
    private const string Worker = "processor";
    private const string NativeTask = "__native_workflow__";

    [Theory]
    [InlineData(2, "WFC_HUB_PROCESSOR_AFFINITY_ENABLED")]
    [InlineData(3, "WFC_HUB_EXTENDED_AFFINITY_ENABLED")]
    public async Task RollbackReplaysOnlyExactFencedAffinityCommits(int protocol, string disabledFlag)
    {
        const string requiredFlag = "WFC_HUB_PROCESSOR_AFFINITY_ENABLED";
        const string extendedFlag = "WFC_HUB_EXTENDED_AFFINITY_ENABLED";
        var originalRequired = Environment.GetEnvironmentVariable(requiredFlag);
        var originalExtended = Environment.GetEnvironmentVariable(extendedFlag);
        try
        {
            Environment.SetEnvironmentVariable(requiredFlag, "true");
            Environment.SetEnvironmentVariable(extendedFlag, "true");
            await using var tasks = new HubTaskStore(Database);
            var definitions = new HubDefinitionStore(tasks);
            var native = new HubNativeWorkflowStore(tasks, definitions);
            var hub = "affinity-replay-" + Guid.NewGuid().ToString("N");
            var id = await StartAsync(tasks, definitions, hub);
            await definitions.RegisterActivityAsync(new(hub, "act", 1, 4), default);

            var first = Assert.Single(await ClaimAsync(tasks, hub));
            var affinity = protocol == 3
                ? new HubProcessorAffinity { PreferredRegion = "eastus", FallbackAfterSeconds = 10 }
                : new HubProcessorAffinity("eastus");
            var activity = new HubNativeDispatch("dispatch", "pointer", 0, "act", 1, Empty)
                { Affinity = affinity };
            var request = new HubNativeCommit(protocol, Worker, first.Epoch, 0, first.Id, Empty,
                "Runnable", true, null, [], [], [activity], [], [activity.DispatchKey]);

            var accepted = await native.CommitAsync(id, request, default);
            Assert.NotNull(accepted);
            Environment.SetEnvironmentVariable(disabledFlag, "false");

            Assert.Equal(accepted with { Replayed = true }, await native.CommitAsync(id, request, default));
            Assert.Null(await native.CommitAsync(id,
                request with { Snapshot = JsonSerializer.SerializeToElement(new { changed = true }) }, default));
            Assert.Null(await native.CommitAsync(id, request with { WorkerId = "another-processor" }, default));
            Assert.Null(await native.CommitAsync(id, request with { Epoch = first.Epoch + 1 }, default));

            var next = Assert.Single(await ClaimAsync(tasks, hub));
            var newCommit = request with { TaskId = next.Id, Epoch = next.Epoch, ExpectedRevision = accepted.Revision };
            await Assert.ThrowsAsync<InvalidOperationException>(() => native.CommitAsync(id, newCommit, default));
            Assert.Equal(accepted.Revision, (await native.GetRuntimeAsync(id, default))!.Revision);
            var history = await new HubWorkflowStore(tasks, new(), new()).HistoryAsync(id, default);
            Assert.Single(history, entry => entry.EventType == "ActivityScheduled");

            Environment.SetEnvironmentVariable(disabledFlag, "true");
            Assert.NotNull(await native.CommitAsync(id, newCommit with { Status = "Complete" }, default));
        }
        finally
        {
            Environment.SetEnvironmentVariable(requiredFlag, originalRequired);
            Environment.SetEnvironmentVariable(extendedFlag, originalExtended);
        }
    }

    [Fact]
    public async Task SchedulerRecoversFutureEventOnceAndPublishingCanWakeAnUnreadInbox()
    {
        await using var tasks = new HubTaskStore(Database);
        var definitions = new HubDefinitionStore(tasks);
        var native = new HubNativeWorkflowStore(tasks, definitions);
        var hub = "event-recovery-" + Guid.NewGuid().ToString("N");
        var id = await StartAsync(tasks, definitions, hub);
        var first = Assert.Single(await ClaimAsync(tasks, hub));
        var wait = new HubNativeCommit(1, Worker, first.Epoch, 0, first.Id, Empty, "Runnable",
            false, null, [], [new("pointer", "signal", "key", DateTime.UnixEpoch)], [], []);
        Assert.NotNull(await native.CommitAsync(id, wait, default));

        var publication = new HubNativeEvent("signal", "key", JsonSerializer.SerializeToElement(42),
            "one-signal", DateTime.UtcNow.AddDays(1));
        await native.PublishEventAsync(hub, publication, default);
        await native.PublishEventAsync(hub, publication, default);
        var scheduler = new HubTimerStore(tasks);
        await scheduler.FireDueAsync(100, default);
        Assert.Empty((await native.GetRuntimeAsync(id, default))!.Inbox);
        Assert.Empty(await ClaimAsync(tasks, hub));

        // Advance the persisted deadline without waiting on the wall clock.
        await using (var due = tasks.DataSource.CreateCommand("""
            UPDATE wfc_scale.hub_native_event SET effective_at=clock_timestamp() - interval '1 second'
            WHERE hub_id=@hub AND request_key=@key RETURNING effective_at
            """))
        {
            due.Parameters.AddWithValue("hub", hub);
            due.Parameters.AddWithValue("key", publication.IdempotencyKey);
            publication = publication with { EffectiveAt = Assert.IsType<DateTime>(await due.ExecuteScalarAsync()) };
        }
        await scheduler.FireDueAsync(100, default);
        var message = Assert.Single((await native.GetRuntimeAsync(id, default))!.Inbox);
        Assert.Equal(42, message.Payload.GetInt32());

        // Simulate missing ready work while the event is already durably in the inbox.
        await using (var remove = tasks.DataSource.CreateCommand("""
            DELETE FROM wfc_scale.hub_task WHERE workflow_id=@id AND task_type='__native_workflow__' AND state=0
            """))
        {
            remove.Parameters.AddWithValue("id", id);
            Assert.Equal(1, await remove.ExecuteNonQueryAsync());
        }
        await native.PublishEventAsync(hub, publication, default);
        var next = Assert.Single(await ClaimAsync(tasks, hub));
        Assert.Equal(message.Id, Assert.Single((await native.GetRuntimeAsync(id, default))!.Inbox).Id);
        Assert.NotNull(await native.CommitAsync(id, wait with
        {
            TaskId = next.Id, Epoch = next.Epoch, ExpectedRevision = 1, ConsumedInbox = [message.Id]
        }, default));

        await native.PublishEventAsync(hub, publication, default);
        await scheduler.FireDueAsync(100, default);
        Assert.Empty((await native.GetRuntimeAsync(id, default))!.Inbox);
        Assert.Empty(await ClaimAsync(tasks, hub));
    }

    private static async Task<Guid> StartAsync(HubTaskStore tasks, HubDefinitionStore definitions, string hub)
    {
        await definitions.RegisterAsync(new(hub, "test", 1, 4, 1,
            JsonSerializer.SerializeToElement(new { executionMode = "native" })), default);
        return await new HubRemoteWorkflowStore(tasks, definitions).StartAsync(new(hub, "test", 1, Empty), default);
    }

    private static Task<IReadOnlyList<HubLeasedTask>> ClaimAsync(HubTaskStore tasks, string hub) =>
        tasks.ClaimAsync(Worker, [hub], [new(hub, NativeTask, 1)], 1, TimeSpan.FromSeconds(30), default);
}

using System.Text.Json;
using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubProcessorExhaustionTests
{
    private static string Database => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("Set WFC_TEST_PG to a disposable test database.");
    private static readonly JsonElement Empty = JsonSerializer.SerializeToElement(new { });
    private readonly string _hub = "processor-exhaustion-" + Guid.NewGuid().ToString("N");

    [Theory]
    [InlineData("native", "__native_workflow__", "Suspended")]
    [InlineData("remote", "__workflow__", "Failed")]
    public async Task FinalLeaseExpiryRecordsExhaustionOnce(string mode, string kind, string state)
    {
        await using var tasks = new HubTaskStore(Database);
        var workflows = new HubWorkflowStore(tasks, new(), new());
        var (id, _) = await StartAsync(tasks, mode);
        var task = await ClaimAsync(tasks, kind);
        Assert.True(await tasks.FailAsync(task.Id, "worker", task.Epoch, "Earlier failure", TimeSpan.Zero, default));
        task = await ClaimAsync(tasks, kind);
        await using var db = await tasks.DataSource.OpenConnectionAsync();
        await ExecuteAsync(db, task.Id, """
            UPDATE wfc_scale.hub_task SET max_attempts=attempts,lease_until=clock_timestamp() WHERE id=@id
            """);

        Assert.True(await tasks.DeadLetterExpiredAsync(default) >= 1);
        var run = Assert.IsType<HubWorkflowStatus>(await workflows.GetAsync(id, default));
        Assert.Equal(state, run.State);
        Assert.Equal("Lease expired after max attempts", run.Error);
        Assert.Equal(mode == "remote", run.CompletedAt.HasValue);
        Assert.Equal("Dead", (await tasks.GetAsync(task.Id, default))!.State);
        Assert.False(await tasks.FailAsync(task.Id, "worker", task.Epoch, "Late failure", TimeSpan.Zero, default));
        await tasks.DeadLetterExpiredAsync(default);
        await workflows.ReconcileDeadAsync(default);
        var exhausted = Assert.Single(await workflows.HistoryAsync(id, default), x => x.EventType == "WorkflowTaskExhausted");
        Assert.Equal(task.Id, exhausted.TaskId);
        Assert.Equal(2, exhausted.Payload!.Value.GetProperty("attempts").GetInt32());
    }

    [Fact]
    public async Task NativeExhaustionPreservesSnapshotAndInboxForExplicitResume()
    {
        await using var tasks = new HubTaskStore(Database);
        var workflows = new HubWorkflowStore(tasks, new(), new());
        var (id, definitions) = await StartAsync(tasks, "native");
        var native = new HubNativeWorkflowStore(tasks, definitions);
        var initial = await ClaimAsync(tasks, "__native_workflow__");
        var snapshot = JsonSerializer.SerializeToElement(new { progress = "saved" });
        var commit = new HubNativeCommit(1, "worker", initial.Epoch, 0, initial.Id, snapshot,
            "Runnable", false, null, [], [new("pointer", "event", "key", DateTime.UtcNow.AddMinutes(-1))], [], []);
        Assert.NotNull(await native.CommitAsync(id, commit, default));
        await native.PublishEventAsync(_hub, new("event", "key", Empty, "published"), default);
        var failed = await ClaimAsync(tasks, "__native_workflow__");
        await using var db = await tasks.DataSource.OpenConnectionAsync();
        await ExecuteAsync(db, failed.Id, "UPDATE wfc_scale.hub_task SET max_attempts=attempts WHERE id=@id");
        Assert.True(await tasks.FailAsync(failed.Id, "worker", failed.Epoch, "Processor failed", TimeSpan.Zero, default));

        var suspended = (await native.GetRuntimeAsync(id, default))!;
        Assert.Equal("Suspended", suspended.Status);
        Assert.Equal(2, suspended.Revision);
        Assert.True(JsonElement.DeepEquals(snapshot, suspended.Snapshot!.Value));
        var pending = Assert.Single(suspended.Inbox);
        Assert.True(await native.ChangeStatusAsync(id, new("Runnable", "resume"), default));
        await workflows.ReconcileDeadAsync(default);
        var resumed = (await native.GetRuntimeAsync(id, default))!;
        Assert.Equal("Runnable", resumed.Status);
        Assert.Equal(3, resumed.Revision);
        Assert.Null((await workflows.GetAsync(id, default))!.Error);
        var resumedMessage = Assert.Single(resumed.Inbox);
        Assert.Equal(pending.Id, resumedMessage.Id);
        Assert.True(JsonElement.DeepEquals(pending.Payload, resumedMessage.Payload));
        var next = await ClaimAsync(tasks, "__native_workflow__");
        Assert.NotEqual(failed.Id, next.Id);
        Assert.NotNull(await native.CommitAsync(id, commit with
        {
            TaskId = next.Id, Epoch = next.Epoch, ExpectedRevision = resumed.Revision,
            ConsumedInbox = [pending.Id], Status = "Complete", Subscriptions = []
        }, default));
        Assert.Single(await workflows.HistoryAsync(id, default), x => x.EventType == "WorkflowTaskExhausted");
    }

    [Fact]
    public async Task NativeStatusChangeCanRetireTheLastAttemptBeforeFailure()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = timeout.Token;
        await using var tasks = new HubTaskStore(Database);
        var workflows = new HubWorkflowStore(tasks, new(), new());
        var (id, definitions) = await StartAsync(tasks, "native");
        var native = new HubNativeWorkflowStore(tasks, definitions);
        var task = await ClaimAsync(tasks, "__native_workflow__");
        await using var locker = await tasks.DataSource.OpenConnectionAsync(ct);
        await ExecuteAsync(locker, task.Id, "UPDATE wfc_scale.hub_task SET max_attempts=attempts WHERE id=@id");
        await using var tx = await locker.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("SELECT id FROM wfc_scale.hub_task WHERE id=@id FOR UPDATE", locker, tx))
        {
            hold.Parameters.AddWithValue("id", task.Id);
            Assert.Equal(task.Id, await hold.ExecuteScalarAsync(ct));
        }
        var suspending = native.ChangeStatusAsync(id, new("Suspended", "suspend"), ct);
        await using var observer = await tasks.DataSource.OpenConnectionAsync(ct);
        await using var blocked = new NpgsqlCommand("""
            SELECT pid FROM pg_stat_activity WHERE @blocker=ANY(pg_blocking_pids(pid)) LIMIT 1
            """, observer);
        var blocker = blocked.Parameters.AddWithValue("blocker", locker.ProcessID);
        object? suspensionPid;
        while ((suspensionPid = await blocked.ExecuteScalarAsync(ct)) is null)
            await Task.Delay(10, ct);
        var failing = tasks.FailAsync(task.Id, "worker", task.Epoch, "Concurrent failure", TimeSpan.Zero, ct);
        blocker.Value = suspensionPid;
        while (await blocked.ExecuteScalarAsync(ct) is null)
            await Task.Delay(10, ct);
        await tx.CommitAsync(ct);
        Assert.True(await suspending);
        Assert.False(await failing);
        Assert.Equal("Workflow status changed", (await tasks.GetAsync(task.Id, ct))!.Error);

        Assert.True(await native.ChangeStatusAsync(id, new("Runnable", "resume"), ct));
        await workflows.ReconcileDeadAsync(ct);
        Assert.Equal("Runnable", (await native.GetRuntimeAsync(id, ct))!.Status);
        Assert.NotEqual(task.Id, (await ClaimAsync(tasks, "__native_workflow__")).Id);
        Assert.DoesNotContain(await workflows.HistoryAsync(id, ct), x => x.EventType == "WorkflowTaskExhausted");
    }

    [Fact]
    public async Task ExhaustionOfAnObsoleteSequentialTaskDoesNotFailTheCurrentRevision()
    {
        await using var tasks = new HubTaskStore(Database);
        var workflows = new HubWorkflowStore(tasks, new(), new());
        var (id, definitions) = await StartAsync(tasks, "remote");
        var task = await ClaimAsync(tasks, "__workflow__");
        var remote = new HubRemoteWorkflowStore(tasks, definitions);
        Assert.NotNull(await remote.CommitAsync(id, new("worker", task.Epoch, 0, task.Id,
            "ScheduleTimer", TimerKey: "wait", DelayMilliseconds: 0), default));
        await new HubTimerStore(tasks).FireDueAsync(100, default);

        // Inject an obsolete leased row with a request key from a previous revision.
        await using var db = await tasks.DataSource.OpenConnectionAsync();
        await ExecuteAsync(db, task.Id, """
            UPDATE wfc_scale.hub_task SET state=1,owner='worker',lease_until=clock_timestamp(),
                attempts=max_attempts WHERE id=@id
            """);
        await tasks.DeadLetterExpiredAsync(default);
        await workflows.ReconcileDeadAsync(default);
        Assert.Equal("Dead", (await tasks.GetAsync(task.Id, default))!.State);
        Assert.Equal("Running", (await workflows.GetAsync(id, default))!.State);
        Assert.DoesNotContain(await workflows.HistoryAsync(id, default), x => x.EventType == "WorkflowTaskExhausted");
        Assert.NotEqual(task.Id, (await ClaimAsync(tasks, "__workflow__")).Id);
    }

    private async Task<(Guid Id, HubDefinitionStore Definitions)> StartAsync(HubTaskStore tasks, string mode)
    {
        var definitions = new HubDefinitionStore(tasks);
        await definitions.RegisterAsync(new(_hub, "flow", 1, 4, 2,
            JsonSerializer.SerializeToElement(new { executionMode = mode })), default);
        var id = await new HubRemoteWorkflowStore(tasks, definitions).StartAsync(new(_hub, "flow", 1, Empty), default);
        return (id, definitions);
    }

    private async Task<HubLeasedTask> ClaimAsync(HubTaskStore tasks, string kind) =>
        Assert.Single(await tasks.ClaimAsync("worker", [_hub], [new(_hub, kind, 1)], 1, TimeSpan.FromSeconds(30), default));

    private static async Task ExecuteAsync(NpgsqlConnection db, Guid id, string sql)
    {
        await using var command = new NpgsqlCommand(sql, db);
        command.Parameters.AddWithValue("id", id);
        Assert.Equal(1, await command.ExecuteNonQueryAsync());
    }
}

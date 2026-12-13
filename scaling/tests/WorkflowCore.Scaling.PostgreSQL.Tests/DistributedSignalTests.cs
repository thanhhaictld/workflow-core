using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using WorkflowCore.Models;
using WorkflowCore.Persistence.EntityFramework;
using WorkflowCore.Persistence.EntityFramework.Models;
using WorkflowCore.Persistence.PostgreSQL;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class DistributedSignalTests
{
    private const string EventName = "DistributedSignalTest";
    private const string Owner = "signal-test";
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
    private static string Connection => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("Set WFC_TEST_PG to a disposable test database.");
    private readonly string _key = Guid.NewGuid().ToString("N");
    private readonly DateTime _now = DateTime.UtcNow;

    [Fact]
    public async Task SignalFansOutToEligibleWaitsAndDuplicateWorkDoesNotWakeThemAgain()
    {
        await using var db = await OpenSchemaAsync();
        await using var provider = CreateProvider();
        var engine = provider.GetRequiredService<DistributedWorkflowEngine>();
        var queue = provider.GetRequiredService<FencedWorkQueue>();
        var first = await AddWorkflowAsync(db, new Wait("first", 1, -60), new Wait("second", 2, -60));
        var second = await AddWorkflowAsync(db, new Wait("third", 1, -60));

        var signal = await engine.PublishEventAsync(EventName, _key, "payload", _now.AddMinutes(-1));
        await DispatchAsync(engine, queue, signal);
        Assert.Equal(new[] { "first", "second", "third" }, await PublishedPointersAsync(db));
        Assert.Equal(3, await DeliveryCountAsync(db, signal));

        await db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO wfc_scale.work_item(id,queue_name,item_key,item_id,due_at)
            VALUES ({Guid.NewGuid()},'event',{$"event:{signal}:replay"},{signal},now())
            """);
        await DispatchAsync(engine, queue, signal);
        Assert.Equal(3, await DeliveryCountAsync(db, signal));

        var history = provider.GetRequiredService<ExecutionHistoryStore>();
        Assert.Equal(2, (await history.ReadAsync(first)).Count(x => x.Event.EventType == "SignalDelivered"));
        Assert.Single(await history.ReadAsync(second), x => x.Event.EventType == "SignalDelivered");
        Assert.Equal(2, (await queue.ClaimAsync("workflow", Owner, 10, Lease, 5, default, first)).Count);
        Assert.Single(await queue.ClaimAsync("workflow", Owner, 10, Lease, 5, default, second));
        await db.Database.ExecuteSqlInterpolatedAsync($"""
            DELETE FROM wfc_scale.work_item WHERE queue_name = 'workflow' AND item_id IN ({first},{second})
            """);
    }

    [Fact]
    public async Task AmbiguousLegacyWaitsOnlyReceiveSignalsEligibleForBothCutoffs()
    {
        await using var db = await OpenSchemaAsync();
        await using var provider = CreateProvider();
        var engine = provider.GetRequiredService<DistributedWorkflowEngine>();
        var queue = provider.GetRequiredService<FencedWorkQueue>();
        var workflowId = await AddWorkflowAsync(db, new Wait("old", 1, -120, Legacy: true),
            new Wait("recent", 1, -5, Legacy: true), new Wait("scoped", 1, 0));

        var old = await engine.PublishEventAsync(EventName, _key, "old", _now.AddHours(-1));
        await DispatchAsync(engine, queue, old);
        Assert.Empty(await PublishedPointersAsync(db));
        Assert.Equal(0, await DeliveryCountAsync(db, old));
        Assert.False(await IsProcessedAsync(db, old));

        var recent = await engine.PublishEventAsync(EventName, _key, "recent", _now.AddMinutes(-1));
        await DispatchAsync(engine, queue, recent);
        Assert.Equal(new[] { "old", "recent" }, await PublishedPointersAsync(db));
        Assert.True(await IsProcessedAsync(db, recent));
        await db.Database.ExecuteSqlInterpolatedAsync($"""
            DELETE FROM wfc_scale.work_item WHERE queue_name = 'workflow' AND item_id = {workflowId}
            """);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StaleSubscriptionIsRevalidatedAfterAcquiringTheWorkflowGate(bool removeSubscription)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = timeout.Token;
        await using var db = await OpenSchemaAsync();
        await using var provider = CreateProvider();
        var engine = provider.GetRequiredService<DistributedWorkflowEngine>();
        var queue = provider.GetRequiredService<FencedWorkQueue>();
        var id = await AddWorkflowAsync(db, new Wait("removed", 1, -60));
        var fence = await queue.AcquireWorkflowAsync(id, Owner, Lease, ct);
        Assert.NotNull(fence);
        await queue.ReleaseGateAsync(fence, ct);

        await using var connection = new NpgsqlConnection(Connection);
        await connection.OpenAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using var hold = new NpgsqlCommand("""
            SELECT workflow_id FROM wfc_scale.workflow_gate WHERE workflow_id = @id FOR UPDATE
            """, connection, transaction);
        hold.Parameters.AddWithValue("id", id);
        Assert.Equal(id, await hold.ExecuteScalarAsync(ct));

        var signal = await engine.PublishEventAsync(EventName, _key, "payload", _now.AddMinutes(-1), ct: ct);
        var dispatch = DispatchAsync(engine, queue, signal, ct);
        await using var blocked = new NpgsqlCommand("""
            SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid)))
            """, connection, transaction);
        while (await blocked.ExecuteScalarAsync(ct) is not true)
        {
            Assert.False(dispatch.IsCompleted);
            await Task.Delay(10, ct);
        }
        var change = removeSubscription
            ? """DELETE FROM wfc."Subscription" WHERE "WorkflowId" = @id"""
            : """UPDATE wfc."Subscription" SET "ExecutionPointerId" = 'obsolete' WHERE "WorkflowId" = @id""";
        await using var command = new NpgsqlCommand(change, connection, transaction);
        command.Parameters.AddWithValue("id", id.ToString());
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
        await transaction.CommitAsync(ct);
        await dispatch;

        Assert.Empty(await PublishedPointersAsync(db));
        Assert.False(await db.Set<PersistedSubscription>().AnyAsync(s => s.WorkflowId == id.ToString(), ct));
        Assert.Equal(0, await DeliveryCountAsync(db, signal));
        Assert.False(await IsProcessedAsync(db, signal));
        Assert.Empty(await queue.ClaimAsync("workflow", Owner, 10, Lease, 5, ct, id));
        var current = await queue.AcquireWorkflowAsync(id, Owner, Lease, ct);
        Assert.NotNull(current);
        Assert.Equal(fence.Revision, current.Revision);
        await queue.ReleaseGateAsync(current, ct);
    }

    private static async Task<PostgresContext> OpenSchemaAsync()
    {
        var db = new PostgresContext(Connection, "wfc");
        await db.Database.MigrateAsync();
        return db;
    }

    private static ServiceProvider CreateProvider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedWorkflowCore(Connection);
        return services.BuildServiceProvider();
    }

    private async Task<Guid> AddWorkflowAsync(PostgresContext db, params Wait[] waits)
    {
        var id = Guid.NewGuid();
        var workflow = new WorkflowInstance { Id = id.ToString(), CreateTime = _now, Status = WorkflowStatus.Runnable };
        foreach (var wait in waits)
        {
            workflow.ExecutionPointers.Add(new ExecutionPointer
            {
                Id = wait.PointerId, StepId = wait.StepId, EventName = EventName, EventKey = _key,
                Status = PointerStatus.WaitingForEvent
            });
            db.Set<PersistedSubscription>().Add(new PersistedSubscription
            {
                SubscriptionId = Guid.NewGuid(), WorkflowId = id.ToString(), StepId = wait.StepId,
                EventName = EventName, EventKey = _key, SubscribeAsOf = _now.AddMinutes(wait.CutoffMinutes),
                ExecutionPointerId = wait.Legacy ? null! : wait.PointerId
            });
        }
        db.Set<PersistedWorkflow>().Add(workflow.ToPersistable(ExtensionMethods.CreateSerializerSettings()));
        await db.SaveChangesAsync();
        return id;
    }

    private static async Task DispatchAsync(DistributedWorkflowEngine engine, FencedWorkQueue queue, Guid signal,
        CancellationToken ct = default)
    {
        var work = Assert.Single(await queue.ClaimAsync("event", Owner, 1, Lease, 5, ct, signal));
        await engine.ExecuteEventAsync(work, Owner, ct);
    }

    private Task<string[]> PublishedPointersAsync(PostgresContext db) => db.Set<PersistedExecutionPointer>()
        .Where(p => p.EventKey == _key && p.EventPublished).OrderBy(p => p.Id).Select(p => p.Id).ToArrayAsync();

    private static Task<int> DeliveryCountAsync(PostgresContext db, Guid eventId) => db.Database.SqlQuery<int>($"""
        SELECT count(*)::int AS "Value" FROM wfc_scale.signal_delivery WHERE event_id = {eventId}
        """).SingleAsync();

    private static Task<bool> IsProcessedAsync(PostgresContext db, Guid eventId) => db.Database.SqlQuery<bool>($"""
        SELECT processed AS "Value" FROM wfc_scale.signal_event WHERE id = {eventId}
        """).SingleAsync();

    private sealed record Wait(string PointerId, int StepId, int CutoffMinutes, bool Legacy = false);
}

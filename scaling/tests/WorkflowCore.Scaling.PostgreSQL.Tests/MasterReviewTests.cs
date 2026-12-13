// Use an isolated PostgreSQL database with the CI migrations through 043.
// These tests exercise the contracts described in the review of 03c01266.
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using WorkflowCore.Hub;
using WorkflowCore.Interface;
using WorkflowCore.Models;
using WorkflowCore.Persistence.EntityFramework.Models;
using WorkflowCore.Persistence.PostgreSQL;
using WorkflowCore.Services;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class MasterReviewTests
{
    private static string Database => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("Set WFC_TEST_PG to a disposable test database.");
    private static readonly JsonElement Empty = JsonSerializer.SerializeToElement(new { });
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
    private readonly string hub = "review-" + Guid.NewGuid().ToString("N");

    private async Task<Guid> Start(HubTaskStore tasks, string mode)
    {
        var definitions = new HubDefinitionStore(tasks);
        await definitions.RegisterAsync(new(hub, "test", 1, 4, 2,
            JsonSerializer.SerializeToElement(new { executionMode = mode })), default);
        return await new HubRemoteWorkflowStore(tasks, definitions)
            .StartAsync(new(hub, "test", 1, Empty), default);
    }

    private Task<IReadOnlyList<HubLeasedTask>> Claim(HubTaskStore tasks, string kind) =>
        tasks.ClaimAsync("worker", [hub], [new(hub, kind, 1)], 1, Lease, default);

    [Theory]
    [InlineData("native", "__native_workflow__")]
    [InlineData("remote", "__workflow__")]
    public async Task ExhaustionMustNotLeaveAReadyRunWithoutWork(string mode, string kind)
    {
        await using var tasks = new HubTaskStore(Database);
        var workflows = new HubWorkflowStore(tasks, new(), new());
        var id = await Start(tasks, mode);
        for (var i = 0; i < 5; i++)
        {
            var task = Assert.Single(await Claim(tasks, kind));
            Assert.True(await tasks.FailAsync(task.Id, "worker", task.Epoch, "test failure", TimeSpan.Zero, default));
        }
        await tasks.DeadLetterExpiredAsync(default);
        await workflows.ReconcileDeadAsync(default);
        await new HubTimerStore(tasks).FireDueAsync(100, default);
        var run = await workflows.GetAsync(id, default);
        Assert.NotNull(run);
        Assert.False(run.State is "Ready" or "Running" && (await Claim(tasks, kind)).Count == 0,
            "Workflow claims to be active after its only processor task became dead.");
    }

    [Theory]
    [InlineData("native", "__native_workflow__")]
    [InlineData("remote", "__workflow__")]
    public async Task StandaloneCompletionMustRejectWorkflowTasks(string mode, string kind)
    {
        await using var tasks = new HubTaskStore(Database);
        await Start(tasks, mode);
        var task = Assert.Single(await Claim(tasks, kind));
        Assert.False(await tasks.CompleteAsync(task.Id, "worker", task.Epoch, "{}", default));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LeaseMustBeValidAfterWaitingForTheRowLock(bool complete)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = timeout.Token;
        await using var tasks = new HubTaskStore(Database);
        var id = await tasks.EnqueueAsync(new(hub, "act", 1, 4), "{}", null, null, ct);
        var task = Assert.Single(await Claim(tasks, "act"));
        await using var db = new NpgsqlConnection(Database);
        await db.OpenAsync(ct);
        Assert.True(await tasks.HeartbeatAsync(id, "worker", task.Epoch, TimeSpan.FromSeconds(3), ct));
        await using var tx = await db.BeginTransactionAsync(ct);
        await using var hold = new NpgsqlCommand("SELECT id FROM wfc_scale.hub_task WHERE id=@id FOR UPDATE", db, tx);
        hold.Parameters.AddWithValue("id", id);
        Assert.Equal(id, await hold.ExecuteScalarAsync(ct));
        var result = complete
            ? tasks.CompleteAsync(id, "worker", task.Epoch, "{}", ct)
            : tasks.FailAsync(id, "worker", task.Epoch, "test", TimeSpan.Zero, ct);
        await using var blocked = new NpgsqlCommand("""
            SELECT EXISTS(SELECT 1 FROM pg_stat_activity
              WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid)))
            """, db, tx);
        while (await blocked.ExecuteScalarAsync(ct) is not true)
            await Task.Delay(10, ct);
        await using var wait = new NpgsqlCommand("""
            SELECT pg_sleep(GREATEST(0, extract(epoch FROM lease_until-clock_timestamp())) + 0.1)
            FROM wfc_scale.hub_task WHERE id=@id
            """, db, tx);
        wait.Parameters.AddWithValue("id", id);
        await wait.ExecuteNonQueryAsync(ct);
        await tx.CommitAsync(ct);
        Assert.False(await result);
    }

    [Fact]
    public async Task PreviouslyAcceptedAffinityCommitCanBeReplayedAfterDisablingNewSubmissions()
    {
        const string flag = "WFC_HUB_PROCESSOR_AFFINITY_ENABLED";
        var prior = Environment.GetEnvironmentVariable(flag);
        try
        {
            Environment.SetEnvironmentVariable(flag, "true");
            await using var tasks = new HubTaskStore(Database);
            var definitions = new HubDefinitionStore(tasks);
            var native = new HubNativeWorkflowStore(tasks, definitions);
            var id = await Start(tasks, "native");
            await definitions.RegisterActivityAsync(new(hub, "act", 1, 4), default);
            var task = Assert.Single(await Claim(tasks, "__native_workflow__"));
            var dispatch = new HubNativeDispatch("key", "ptr", 0, "act", 1, Empty) { Affinity = new("us") };
            var request = new HubNativeCommit(2, "worker", task.Epoch, 0, task.Id, Empty, "Runnable",
                false, null, [], [], [dispatch], [], ["key"]);
            var first = await native.CommitAsync(id, request, default);
            Assert.NotNull(first);
            Environment.SetEnvironmentVariable(flag, "false");
            var retry = await native.CommitAsync(id, request, default);
            Assert.Equal(first with { Replayed = true }, retry);
        }
        finally { Environment.SetEnvironmentVariable(flag, prior); }
    }

    [Fact]
    public async Task FutureEventDoesNotScheduleAnEmptyWorkflowTurn()
    {
        await using var tasks = new HubTaskStore(Database);
        var native = new HubNativeWorkflowStore(tasks, new(tasks));
        var id = await Start(tasks, "native");
        var task = Assert.Single(await Claim(tasks, "__native_workflow__"));
        var request = new HubNativeCommit(1, "worker", task.Epoch, 0, task.Id, Empty, "Runnable",
            false, null, [], [new("ptr", "event", "key", DateTime.UtcNow)], [], []);
        Assert.NotNull(await native.CommitAsync(id, request, default));
        await native.PublishEventAsync(hub, new("event", "key", Empty, "req", DateTime.UtcNow.AddDays(1)), default);
        Assert.Empty((await native.GetRuntimeAsync(id, default))!.Inbox);
        Assert.Empty(await Claim(tasks, "__native_workflow__"));
    }

    [Fact]
    public async Task SubscriptionSnapshotCanBeEnumeratedWhileSubscriptionsChange()
    {
        var store = new MemoryPersistenceProvider();
        var now = DateTime.UtcNow;
        Task<string> Add() => store.CreateEventSubscription(new EventSubscription
            { EventName = "review", EventKey = hub, SubscribeAsOf = now });
        await Add();
        await Add();
        using var items = (await store.GetSubscriptions("review", hub, now)).GetEnumerator();
        Assert.True(items.MoveNext());
        await Add();
        Assert.True(items.MoveNext());
    }

    [Fact]
    public async Task HistoricalSignalOnlyWakesTheEligibleParallelBranch()
    {
        await using var db = new PostgresContext(Database, "wfc");
        await db.Database.MigrateAsync();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributedWorkflowCore(Database);
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<IWorkflowHost>().RegisterWorkflow<ProbeWorkflow, WaitData>();
        var engine = provider.GetRequiredService<DistributedWorkflowEngine>();
        var queue = provider.GetRequiredService<FencedWorkQueue>();
        var id = await engine.StartAsync("review-wait", new WaitData { Key = hub });
        var subscriptions = db.Set<PersistedSubscription>().AsNoTracking().Where(s => s.WorkflowId == id.ToString());
        for (var i = 0; i < 10 && await subscriptions.CountAsync() < 2; i++)
        {
            var work = Assert.Single(await queue.ClaimAsync("workflow", "probe", 1, Lease, 5, default, id));
            var gate = await queue.AcquireWorkflowAsync(id, "probe", Lease, default);
            Assert.NotNull(gate);
            try { await engine.ExecuteWorkflowAsync(work, gate, "probe", default); }
            finally { await queue.ReleaseGateAsync(gate, default); }
        }
        var subs = await subscriptions.ToListAsync();
        Assert.Equal(2, subs.Count);
        var effective = DateTime.UtcNow.AddHours(-1);
        var eventId = await engine.PublishEventAsync("Review", hub, "hi", effective);
        var item = Assert.Single(await queue.ClaimAsync("event", "probe", 1, Lease, 5, default, eventId));
        await engine.ExecuteEventAsync(item, "probe", default);
        var pointers = await db.Set<PersistedExecutionPointer>().AsNoTracking().Where(p => p.EventKey == hub).ToListAsync();
        foreach (var sub in subs)
            Assert.Equal(sub.SubscribeAsOf <= effective, pointers.Single(p => p.Id == sub.ExecutionPointerId).EventPublished);
    }

    public sealed class WaitData { public string Key { get; set; } = ""; }
    public sealed class ProbeWorkflow : IWorkflow<WaitData>
    {
        public string Id => "review-wait";
        public int Version => 1;
        public void Build(IWorkflowBuilder<WaitData> builder) =>
            builder.StartWith(c => ExecutionResult.Next()).Parallel()
                .Do(a => a.WaitFor("Review", d => d.Key, d => DateTime.UtcNow.AddDays(-1)).Then(c => ExecutionResult.Next()))
                .Do(a => a.WaitFor("Review", d => d.Key, d => DateTime.UtcNow.AddMinutes(-5)).Then(c => ExecutionResult.Next()))
                .Join().Then(c => ExecutionResult.Next());
    }
}

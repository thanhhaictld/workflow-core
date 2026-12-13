using System.Diagnostics.Metrics;
using System.Text.Json;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubTimerTelemetryTests
{
    [Fact]
    public async Task CommittedTimersRecordOneFiringAndLagSamplePerMode()
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG")
            ?? throw new InvalidOperationException("Set WFC_TEST_PG to a disposable PostgreSQL database.");
        await using var tasks = new HubTaskStore(database);
        var definitions = new HubDefinitionStore(tasks);
        var remote = new HubRemoteWorkflowStore(tasks, definitions);
        var native = new HubNativeWorkflowStore(tasks, definitions);
        var history = new HubWorkflowStore(tasks, new(), new());
        var scheduler = new HubTimerStore(tasks);
        var empty = JsonSerializer.SerializeToElement(new { });
        var hub = "timer-telemetry-" + Guid.NewGuid().ToString("N");
        var fired = new List<long>();
        var lags = new List<double>();

        bool IsForTestHub(ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (var tag in tags)
                if (tag.Key == "hub" && Equals(tag.Value, hub)) return true;
            return false;
        }

        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, activeListener) =>
            {
                if (instrument.Meter.Name == HubTelemetry.MeterName && instrument.Name is
                    "workflow_hub_timer_fired" or "workflow_hub_timer_fire_lag_seconds")
                    activeListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            if (IsForTestHub(tags)) fired.Add(value);
        });
        listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
        {
            if (IsForTestHub(tags)) lags.Add(value);
        });
        listener.Start();

        async Task<HubLeasedTask> ClaimAsync(string type) => Assert.Single(await tasks.ClaimAsync(
            "processor", [hub], [new(hub, type, 1)], 1, TimeSpan.FromSeconds(30), default));

        await definitions.RegisterAsync(new(hub, "native", 1, 4, 1,
            JsonSerializer.SerializeToElement(new { executionMode = "native" })), default);
        var nativeId = await remote.StartAsync(new(hub, "native", 1, empty), default);
        var lease = await ClaimAsync("__native_workflow__");
        var nativeCommit = new HubNativeCommit(1, "processor", lease.Epoch, 0, lease.Id, empty,
            "Runnable", false, DateTime.UnixEpoch, [], [], [], [], Timer: new("pointer", 0));
        Assert.NotNull(await native.CommitAsync(nativeId, nativeCommit, default));
        await scheduler.FireDueAsync(100, default);
        Assert.Single(await history.HistoryAsync(nativeId, default), entry => entry.EventType == "TimerFired");
        Assert.Equal(1L, Assert.Single(fired));
        Assert.True(Assert.Single(lags) >= 0);
        // Acknowledge the native wake so it cannot be claimed while preparing the cancellation case.
        var wake = await ClaimAsync("__native_workflow__");
        Assert.NotNull(await native.CommitAsync(nativeId, nativeCommit with
        {
            TaskId = wake.Id, Epoch = wake.Epoch, ExpectedRevision = 1, Status = "Complete", WakeAt = null
        }, default));

        await definitions.RegisterAsync(new(hub, "remote", 1, 4, 1, empty), default);
        var remoteId = await remote.StartAsync(new(hub, "remote", 1, empty), default);
        var remoteLease = await ClaimAsync("__workflow__");
        Assert.NotNull(await remote.CommitAsync(remoteId, new("processor", remoteLease.Epoch,
            0, remoteLease.Id, "ScheduleTimer", TimerKey: "remote-timer", DelayMilliseconds: 0), default));
        await scheduler.FireDueAsync(100, default);
        Assert.Single(await history.HistoryAsync(remoteId, default), entry => entry.EventType == "TimerFired");
        Assert.Equal(new long[] { 1, 1 }, fired);
        Assert.Equal(2, lags.Count);
        Assert.True(lags[1] >= 0);

        var cancelledId = await remote.StartAsync(new(hub, "native", 1, empty), default);
        var cancelledLease = await ClaimAsync("__native_workflow__");
        Assert.NotNull(await native.CommitAsync(cancelledId, nativeCommit with
        {
            TaskId = cancelledLease.Id, Epoch = cancelledLease.Epoch
        }, default));
        Assert.True(await native.ChangeStatusAsync(cancelledId, new("Suspended", "suspend"), default));
        await scheduler.FireDueAsync(100, default);
        await scheduler.FireDueAsync(100, default);
        var cancelledHistory = await history.HistoryAsync(cancelledId, default);
        Assert.Single(cancelledHistory, entry => entry.EventType == "TimerCancelled");
        Assert.DoesNotContain(cancelledHistory, entry => entry.EventType == "TimerFired");
        Assert.Equal(new long[] { 1, 1 }, fired);
        Assert.Equal(2, lags.Count);
    }
}

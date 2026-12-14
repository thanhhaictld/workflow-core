using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using WorkflowCore.RemoteExecution;
using WorkflowCore.RemoteExecution.Portable;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class PortableDecisionTests
{
    private sealed record Vector(string WorkflowId, DateTimeOffset DecisionAt, PortableDefinition Definition,
        Dictionary<string, JsonElement> Input, Dictionary<string, JsonElement> ActivityInput,
        Dictionary<string, JsonElement> ActivityResult, DateTimeOffset ExpectedDeadline,
        JsonElement EventData, Dictionary<string, JsonElement> FinalData);

    [Fact]
    public void PublishedDefinitionPreservesZeroStepIndexAndPortableIdentity()
    {
        using var fixture = JsonDocument.Parse(
            File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "portable-sequential.json")));
        var expected = fixture.RootElement.GetProperty("definition");
        var definition = expected.Deserialize<PortableDefinition>(new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
        var services = new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddPortableWorkflow("portable-tests", definition, partitions: 4);
        using var provider = services.BuildServiceProvider();
        var published = Assert.Single(provider.GetRequiredService<HubNativeCatalog>().Definitions);

        Assert.Equal(0, published.Metadata.GetProperty("steps")[0].GetProperty("stepId").GetInt32());
        Assert.Equal(1, published.Metadata.GetProperty("portableFormatVersion").GetInt32());
        Assert.True(JsonElement.DeepEquals(expected, published.Metadata.GetProperty("definition")));
    }

    [Fact]
    public void SequentialVectorRetainsExactValuesAndDurableWaits()
    {
        var fixture = JsonSerializer.Deserialize<Vector>(
            File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "portable-sequential.json")),
            new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
        var runtime = new PortableRuntime(fixture.WorkflowId, null, fixture.Input, [], fixture.DecisionAt);

        PortableDecision Next(params PortableInbox[] inbox)
        {
            var decision = PortableWorkflow.Decide(fixture.Definition, runtime with { Inbox = inbox });
            runtime = runtime with { Snapshot = decision.Snapshot };
            return decision;
        }

        Assert.Equal("Runnable", Next().Snapshot.Status);
        var scheduled = Next();
        var activity = Assert.IsType<PortableActivity>(scheduled.Activity);
        Assert.Equal("run-1:0:1", activity.DispatchKey);
        AssertData(fixture.ActivityInput, activity.Input);
        var activityDone = Next(new PortableInbox(1, activity.PointerId, "activity", "stale"),
            new PortableInbox(2, activity.PointerId, "activity", activity.DispatchKey, fixture.ActivityResult));
        Assert.Equal(new long[] { 2 }, activityDone.Consumed);
        Assert.DoesNotContain("Result", scheduled.Snapshot.Data.Keys);

        Assert.Equal(fixture.ExpectedDeadline, Next().Snapshot.WakeAt);
        runtime = runtime with { DecisionAt = fixture.ExpectedDeadline.AddMilliseconds(-1) };
        Assert.Equal(fixture.ExpectedDeadline, Next().Snapshot.WakeAt);
        runtime = runtime with { DecisionAt = fixture.ExpectedDeadline };
        Assert.Null(Next().Snapshot.WakeAt);

        Assert.Equal(new PortableSubscription("run-1:2", "approved", "example"), Next().Subscription);
        var completed = Next(new PortableInbox(3, "run-1:2", "event", EventData: fixture.EventData));
        Assert.Equal("Complete", completed.Snapshot.Status);
        Assert.Equal(new long[] { 3 }, completed.Consumed);
        AssertData(fixture.FinalData, completed.Snapshot.Data);
    }

    private static void AssertData(IReadOnlyDictionary<string, JsonElement> expected,
        IReadOnlyDictionary<string, JsonElement> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        foreach (var (key, value) in expected)
            Assert.True(JsonElement.DeepEquals(value, actual[key]), $"Unexpected JSON for {key}");
    }
}

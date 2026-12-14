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

    private sealed record BranchCase(string Name, Dictionary<string, JsonElement> Input, int Next, string Status);

    private sealed record BranchVector(string WorkflowId, DateTimeOffset DecisionAt, PortableDefinition Definition,
        BranchCase[] Cases);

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

    [Fact]
    public void BranchVectorSelectsOnlyOneDurablePath()
    {
        var fixture = JsonSerializer.Deserialize<BranchVector>(
            File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "portable-branch.json")),
            new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
        foreach (var test in fixture.Cases)
        {
            var start = new PortableSnapshot(PortableWorkflow.FormatVersion, 0, "Runnable", test.Input);
            var runtime = new PortableRuntime(fixture.WorkflowId, start, test.Input, [], fixture.DecisionAt);
            var chosen = PortableWorkflow.Decide(fixture.Definition, runtime);
            Assert.Equal(test.Next, chosen.Snapshot.StepIndex);
            Assert.Equal(test.Status, chosen.Snapshot.Status);
            Assert.Null(chosen.Activity);
            Assert.Null(chosen.Subscription);
            AssertData(test.Input, chosen.Snapshot.Data);
            if (test.Status == "Failed")
                Assert.Equal("branch input must be a JSON boolean", chosen.Snapshot.Error);
            if (test.Status == "Runnable")
            {
                var waiting = PortableWorkflow.Decide(fixture.Definition, runtime with { Snapshot = chosen.Snapshot });
                Assert.Equal(new PortableSubscription("branch-run:1", "reviewed", "demo"), waiting.Subscription);
            }
        }

        var branch = fixture.Definition.Steps[0];
        var backward = branch with { Branch = branch.Branch! with { IfTrue = 0 } };
        Assert.Throws<ArgumentException>(() => PortableWorkflow.Validate(
            fixture.Definition with { Steps = [backward, fixture.Definition.Steps[1]] }));
    }
}

using System.Text.Json;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubProcessorTopologyTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [Fact]
    public void OldRegistrationWithoutTopologyStillRoundTrips()
    {
        var registration = new HubPushProcessorRegistration(Guid.NewGuid(), 4, 16, 8, []);
        var json = JsonSerializer.Serialize(registration, Json);
        Assert.DoesNotContain("\"topology\"", json);
        Assert.Null(JsonSerializer.Deserialize<HubPushProcessorRegistration>(json, Json)!.Topology);
    }

    [Fact]
    public void RegistrationCarriesStableTopologyAcrossProcessorIncarnations()
    {
        var topology = new HubProcessorTopology("eastus", "node-01", "zone-1");
        topology.Validate();
        var first = new HubPushProcessorRegistration(Guid.NewGuid(), 4, 16, 8, []) { Topology = topology };
        var second = first with { ProcessorId = Guid.NewGuid() };
        var copy = JsonSerializer.Deserialize<HubPushProcessorRegistration>(JsonSerializer.Serialize(second, Json), Json)!;
        Assert.NotEqual(first.ProcessorId, copy.ProcessorId);
        Assert.Equal(topology, copy.Topology);
    }

    [Theory]
    [InlineData("", null, null)]
    [InlineData("east us", null, null)]
    [InlineData(null, "node-01", null)]
    [InlineData(null, null, "zone-1")]
    [InlineData("eastus", "node/01", null)]
    public void InvalidTopologyIsRejected(string? region, string? node, string? zone)
    {
        Assert.Throws<ArgumentException>(() => new HubProcessorTopology(region, node, zone).Validate());
    }

    [Fact]
    public void OversizedIdentifiersAreRejected()
    {
        Assert.Throws<ArgumentException>(() => new HubProcessorTopology(new string('a', 129)).Validate());
    }

    [Fact]
    public void UnconstrainedTasksAcceptLegacyProcessors()
    {
        Assert.True(new HubProcessorAffinity().Matches(null));
    }

    [Theory]
    [InlineData("eastus", "node-01", true)]
    [InlineData("eastus", "node-02", false)]
    [InlineData("westeurope", "node-01", false)]
    [InlineData("eastus", null, false)]
    [InlineData(null, null, false)]
    [InlineData("EastUS", "node-01", false)]
    public void RequiredNodeIsExactAndRegionScoped(string? region, string? node, bool expected)
    {
        var topology = new HubProcessorTopology(region, node);
        Assert.Equal(expected, new HubProcessorAffinity("eastus", "node-01").Matches(topology));
    }

    [Fact]
    public void RequiredRegionDoesNotRequireSpecificNode()
    {
        var affinity = new HubProcessorAffinity("eastus");
        Assert.True(affinity.Matches(new("eastus", "node-01")));
        Assert.True(affinity.Matches(new("eastus", "node-02")));
        Assert.True(affinity.Matches(new("eastus")));
        Assert.False(affinity.Matches(new("westeurope", "node-01")));
        Assert.False(affinity.Matches(null));
    }

    [Fact]
    public void NodeAffinityWithoutRegionIsRejected()
    {
        Assert.Throws<ArgumentException>(() => new HubProcessorAffinity(RequiredNodeId: "node-01").Validate());
    }
}

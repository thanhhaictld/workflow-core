using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubTopologyAuthorizationTests
{
    [Fact]
    public void OnlyIndependentCredentialVerifiesExactTopology()
    {
        var topology = new HubProcessorTopology("eastus","node-01","zone-1");
        var key = new string('x', 48);
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)));
        var config = JsonSerializer.Serialize(new Dictionary<string, HubProcessorTopology> { [hash] = topology });
        Assert.Null(HubTopologyAuthorization.Verify(topology,null,config));
        Assert.Equal(topology,HubTopologyAuthorization.Verify(topology,key,config));
        Assert.Throws<UnauthorizedAccessException>(() => HubTopologyAuthorization.Verify(topology,new string('y',48),config));
        Assert.Throws<UnauthorizedAccessException>(() => HubTopologyAuthorization.Verify(topology with { NodeId = "node-02" },key,config));
        Assert.Throws<UnauthorizedAccessException>(() => HubTopologyAuthorization.Verify(topology,key,null));
    }

    [Fact]
    public void LabelsAreVerifiedAndSnapshottedRatherThanSelfAsserted()
    {
        var labels = new Dictionary<string,string> { ["network"] = "private", ["pool"] = "backup" };
        var topology = new HubProcessorTopology("eastus","node-01") { Labels = labels };
        var key = new string('z', 48);
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)));
        var config = JsonSerializer.Serialize(new Dictionary<string, HubProcessorTopology> { [hash] = topology });
        var verified = HubTopologyAuthorization.Verify(topology,key,config);
        Assert.NotNull(verified);
        Assert.Equal("private",verified.Labels!["network"]);
        labels["network"] = "public";
        Assert.Equal("private",verified.Labels["network"]);
        Assert.Throws<UnauthorizedAccessException>(() => HubTopologyAuthorization.Verify(topology,key,config));
        Assert.Throws<UnauthorizedAccessException>(() => HubTopologyAuthorization.Verify(topology with { Labels = null },key,config));
        Assert.Null(HubTopologyAuthorization.Verify(topology,null,config));
    }
}

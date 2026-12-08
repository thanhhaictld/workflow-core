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
}

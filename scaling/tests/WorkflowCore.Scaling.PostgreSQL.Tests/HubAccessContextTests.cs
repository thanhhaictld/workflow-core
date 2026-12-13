using WorkflowCore.Hub.Gateway;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubAccessContextTests
{
    [Fact]
    public void GrantsAreExplicitCaseSensitiveAndOperationScoped()
    {
        var access = new HubAccessContext("issuer-a:processor-1",
            [("hub-a", HubPermissions.TaskClaim), ("hub-b", HubPermissions.WorkflowRead)]);
        Assert.True(access.Allows("hub-a", HubPermissions.TaskClaim));
        Assert.False(access.Allows("hub-b", HubPermissions.TaskClaim));
        Assert.False(access.Allows("Hub-A", HubPermissions.TaskClaim));
        Assert.False(access.Allows(null, HubPermissions.TaskClaim));
        Assert.False(access.Allows("hub-a", HubPermissions.WorkflowRead));
        Assert.True(access.Allows("hub-b", HubPermissions.WorkflowRead));
        Assert.Throws<ArgumentException>(() => new HubAccessContext("principal", [("*", HubPermissions.TaskClaim)]));
        Assert.Throws<ArgumentException>(() => new HubAccessContext("principal", [("hub-a", "*")]));
    }

    [Fact]
    public void LeaseOwnersAreStableAcrossReconnectsAndDifferentAcrossPrincipals()
    {
        var a = new HubAccessContext("issuer-a:processor-1", []);
        var reconnect = new HubAccessContext("issuer-a:processor-1", []);
        var b = new HubAccessContext("issuer-b:processor-1", []);
        const string worker = "push:0123456789abcdef0123456789abcdef:1";
        Assert.Equal(a.BindWorker(worker), reconnect.BindWorker(worker));
        Assert.NotEqual(a.BindWorker(worker), b.BindWorker(worker));
        Assert.NotEqual(a.BindWorker(worker), a.BindWorker(worker + "0"));
        Assert.StartsWith(a.LeaseOwnerPrefix, a.BindWorker(worker));
        Assert.True(a.BindWorker(new string('x', 128)).Length <= 128);
        Assert.Throws<ArgumentException>(() => a.BindWorker(""));
        Assert.Throws<ArgumentException>(() => a.BindWorker(new string('x', 129)));
    }

    [Fact]
    public void GrantCollectionIsCopied()
    {
        var grants = new List<(string Hub, string Permission)> { ("hub-a", HubPermissions.TaskClaim) };
        var access = new HubAccessContext("principal", grants);
        grants.Add(("hub-b", HubPermissions.TaskClaim));
        Assert.False(access.Allows("hub-b", HubPermissions.TaskClaim));
    }
}

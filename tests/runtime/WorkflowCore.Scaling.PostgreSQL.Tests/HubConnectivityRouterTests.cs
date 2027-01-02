using System.Diagnostics;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubConnectivityRouterTests
{
    private static HubConnectivityRouter.LogicalPeer Peer() =>
        new("https://owner", new(Guid.NewGuid(), Guid.NewGuid(), "owner"));

    private static HubPushGrant Grant(long sequence) =>
        new(sequence, "hub", 0, 1, HubPushTaskKind.Activity, 1);

    [Fact]
    public void FailedHandshakeReturnsQueuedGrantsWithoutRecovery()
    {
        var peer = Peer();
        Assert.True(peer.Batches.Writer.TryWrite([Grant(1), Grant(2)]));
        Assert.True(peer.Batches.Writer.TryWrite([Grant(3)]));
        peer.Failed = true;
        Assert.False(peer.TryBeginDispatch(out _));

        var results = peer.DrainFailed().ToArray();
        Assert.Equal(new long[] { 1, 2, 3 }, results.Select(r => r.Grant.Sequence));
        Assert.All(results, result =>
        {
            Assert.Equal(peer.Identity.SessionId, result.SessionId);
            Assert.Empty(result.Tasks);
            Assert.False(result.Uncertain);
        });
        Assert.False(peer.Batches.Writer.TryWrite([Grant(4)]));
    }

    [Fact]
    public void StreamFailureOnlyReconcilesAttemptedGrantsWithoutReplies()
    {
        var peer = Peer();
        Assert.True(peer.Batches.Writer.TryWrite([Grant(1), Grant(2)]));
        Assert.True(peer.Batches.Writer.TryWrite([Grant(3)]));
        Assert.True(peer.TryBeginDispatch(out var batch));
        Assert.Equal(2, batch.Length);
        peer.Validate(new(peer.Identity.SessionId, Grant(2), []));
        peer.Complete(2);
        peer.Failed = true;

        var results = peer.DrainFailed().ToDictionary(r => r.Grant.Sequence);
        Assert.True(results[1].Uncertain);
        Assert.False(results.ContainsKey(2));
        Assert.False(results[3].Uncertain);
        Assert.Empty(peer.DrainFailed());
    }

    [Fact]
    public void FaultWindowExemptsOnlyTheHeldGrantOnItsOwnStream()
    {
        var peer = Peer();
        var other = Peer();
        Assert.True(peer.Batches.Writer.TryWrite([Grant(1), Grant(2)]));
        Assert.True(other.Batches.Writer.TryWrite([Grant(1)]));
        Assert.True(peer.TryBeginDispatch(out _));
        Assert.True(other.TryBeginDispatch(out _));
        peer.HoldForFaultWindow(1);
        Assert.Throws<InvalidOperationException>(() => peer.Validate(new(peer.Identity.SessionId, Grant(1), [])));

        var later = Stopwatch.GetTimestamp() + 4 * Stopwatch.Frequency;
        Assert.True(other.HasStalled(later));
        Assert.True(peer.HasStalled(later));
        peer.Complete(2);
        Assert.False(peer.HasStalled(later));

        // An interrupted hold still needs recovery for the committed lease.
        var held = Assert.Single(peer.DrainFailed());
        Assert.Equal(Grant(1), held.Grant);
        Assert.True(held.Uncertain);
    }

    [Fact]
    public void CompletingAHeldDeliveryLeavesLaterGrantsUnderTheWatchdog()
    {
        var peer = Peer();
        Assert.True(peer.Batches.Writer.TryWrite([Grant(1)]));
        Assert.True(peer.TryBeginDispatch(out _));
        peer.HoldForFaultWindow(1);
        peer.Complete(1);

        Assert.True(peer.Batches.Writer.TryWrite([Grant(2)]));
        Assert.True(peer.TryBeginDispatch(out _));
        Assert.True(peer.HasStalled(Stopwatch.GetTimestamp() + 4 * Stopwatch.Frequency));
        Assert.Equal(Grant(2), Assert.Single(peer.DrainFailed()).Grant);
    }
}

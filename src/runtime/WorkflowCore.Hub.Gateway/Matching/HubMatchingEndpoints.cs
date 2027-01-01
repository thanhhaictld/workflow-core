namespace WorkflowCore.Hub.Gateway;

internal static class HubMatchingEndpoints
{
    internal static void MapMatching(this RouteGroupBuilder routes)
    {
        routes.MapGet("/matching/owner/{hub}", async (string hub,
            HubMatchingOwnership ownership, CancellationToken ct) =>
        {
            if (!ownership.Enabled) return Results.NotFound();
            var lease = await ownership.ReadAsync(hub, ct);
            return lease is null ? Results.NotFound() :
                Results.Ok(new { lease.HubId, lease.OwnerId, lease.OwnerUrl,
                    lease.Epoch, lease.LeaseUntil, ThisNode = ownership.NodeId });
        });

        routes.MapGet("/matching/partitions/{hub}", async (string hub,
            HubMatchingOwnership ownership, CancellationToken ct) =>
        {
            if (!ownership.Sharded) return Results.NotFound();
            if (string.IsNullOrWhiteSpace(hub) || hub.Length > 80)
                return Results.BadRequest(new { error = "Invalid hub" });
            var leases = await ownership.ListPartitionsAsync(hub, ct);
            return Results.Ok(new { hub, partitions = ownership.PartitionCount,
                thisNode = ownership.NodeId,
                owners = leases.Select(l => new {
                    l.Partition, l.OwnerId, l.OwnerUrl, l.Epoch, l.LeaseUntil,
                    Active = l.LeaseUntil > DateTime.UtcNow
                }) });
        });
    }
}

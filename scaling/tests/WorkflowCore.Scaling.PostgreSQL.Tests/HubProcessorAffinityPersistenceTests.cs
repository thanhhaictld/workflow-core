using Npgsql;
using WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubProcessorAffinityPersistenceTests
{
    [Fact]
    public async Task P1DatabaseGuardRejectsConstrainedWritesAndReadsLegacyCandidates()
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG")
            ?? throw new InvalidOperationException("WFC_TEST_PG is required for affinity persistence tests");
        var hub = "affinity-p1-" + Guid.NewGuid().ToString("N");
        var id = Guid.NewGuid();
        await using var db = new NpgsqlConnection(database);
        await db.OpenAsync();
        try
        {
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload)
                VALUES (@id,@hub,0,'activity',1,'{}')
                """, db))
            {
                insert.Parameters.AddWithValue("id", id);
                insert.Parameters.AddWithValue("hub", hub);
                await insert.ExecuteNonQueryAsync();
            }
            await using (var update = new NpgsqlCommand("""
                UPDATE wfc_scale.hub_task SET required_region='eastus',required_node_id='node-01' WHERE id=@id
                """, db))
            {
                update.Parameters.AddWithValue("id", id);
                var error = await Assert.ThrowsAsync<PostgresException>(() => update.ExecuteNonQueryAsync());
                Assert.Equal(PostgresErrorCodes.CheckViolation, error.SqlState);
                Assert.Equal("ck_hub_task_affinity_p1_disabled", error.ConstraintName);
            }
            await using var tasks = new HubTaskStore(database);
            var reader = new HubCandidateReader(tasks);
            var horizon = await reader.CaptureHorizonAsync(hub, 0, 64, default);
            var page = await reader.ReadPageAsync(hub, 0, HubCandidateStream.Ready, horizon, null, 8, 4096, default);
            Assert.Null(Assert.Single(page.Items).Affinity);
            var hydrated = await reader.HydrateAsync(hub, 0, 64, [id], 4096, default);
            Assert.Null(Assert.Single(hydrated.Items).Affinity);
        }
        finally
        {
            await using var cleanup = new NpgsqlCommand("DELETE FROM wfc_scale.hub_task WHERE id=@id", db);
            cleanup.Parameters.AddWithValue("id", id);
            await cleanup.ExecuteNonQueryAsync();
        }
    }
}

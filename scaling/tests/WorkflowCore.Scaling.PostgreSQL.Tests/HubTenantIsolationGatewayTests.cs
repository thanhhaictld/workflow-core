using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubTenantIsolationGatewayTests
{
    private const string DevToken = "development-token-for-gateway-tests";
    private static bool CutoverEnabled => Environment.GetEnvironmentVariable("WFC_TEST_HUB_TENANT_ISOLATION") == "1";
    private static string Database => Environment.GetEnvironmentVariable("WFC_TEST_PG")
        ?? throw new InvalidOperationException("WFC_TEST_PG is required for tenant isolation tests");
    private static JsonElement Empty => JsonSerializer.SerializeToElement(new { });

    [Theory]
    [InlineData("TRUE")]
    [InlineData("tRuE")]
    [InlineData("1")]
    public async Task EnabledModeRequiresResolverEvenWithDevelopmentToken(string flag)
    {
        await using var host = new Host("Host=localhost;Database=unused", null);
        Assert.Contains(nameof(IHubAccessContextResolver),
            Assert.Throws<InvalidOperationException>(() => host.Map(flag)).Message);
    }

    [Theory]
    [InlineData("WFC_HUB_TRANSPORT", "grpc")]
    [InlineData("WFC_HUB_CONNECTIVITY_MODE", "distributed")]
    [InlineData("WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION", "True")]
    public async Task UnqualifiedTransportsFailStartupBeforeDatabaseAccess(string key, string value)
    {
        var old = Environment.GetEnvironmentVariable(key);
        try
        {
            Environment.SetEnvironmentVariable(key, value);
            await using var host = new Host("Host=localhost;Database=unused", new Resolver("test"));
            Assert.Contains("requires REST/SSE", Assert.Throws<InvalidOperationException>(() => host.Map("1")).Message);
        }
        finally { Environment.SetEnvironmentVariable(key, old); }
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("2")]
    public async Task InvalidModeFailsStartupEvenWithDevelopmentToken(string flag)
    {
        await using var host = new Host("Host=localhost;Database=unused", null);
        Assert.Contains("WFC_HUB_TENANT_ISOLATION_ENABLED",
            Assert.Throws<InvalidOperationException>(() => host.Map(flag)).Message);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("FALSE")]
    [InlineData("0")]
    public async Task ExplicitlyDisabledAndUnsetModesUseDevelopmentAuthentication(string? flag)
    {
        await using var host = new Host("Host=localhost;Database=unused", null);
        host.Map(flag);
        await host.App.StartAsync();
        using var client = host.Client("unverified-principal");
        using var response = await client.GetAsync("/api/hub/diagnostics");
        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task UnvalidatedEventConstraintFailsStartup()
    {
        if (!CutoverEnabled) return;
        var name = "hub_isolation_startup_" + Guid.NewGuid().ToString("N");
        await using var admin = new NpgsqlConnection(Database);
        await admin.OpenAsync();
        await using var create = new NpgsqlCommand($"CREATE DATABASE {name}", admin);
        await create.ExecuteNonQueryAsync();
        try
        {
            var connection = new NpgsqlConnectionStringBuilder(Database) { Database = name, Pooling = false };
            await using var db = new NpgsqlConnection(connection.ConnectionString);
            await db.OpenAsync();
            await using var init = new NpgsqlCommand("CREATE SCHEMA wfc_scale", db);
            await init.ExecuteNonQueryAsync();
            foreach (var file in new[]
            {
                "007_hub_gateway", "008_hub_workflows", "009_hub_task_attempts", "010_hub_remote_scheduler",
                "044_hub_tenant_isolation", "045_hub_tenant_isolation_integrity"
            })
            {
                await using var migration = new NpgsqlCommand(ReadMigration(file), db);
                await migration.ExecuteNonQueryAsync();
            }
            await using var invalidate = new NpgsqlCommand("""
                ALTER TABLE wfc_scale.hub_workflow_event DROP CONSTRAINT fk_hub_event_task_scope;
                ALTER TABLE wfc_scale.hub_workflow_event ADD CONSTRAINT fk_hub_event_task_scope
                    FOREIGN KEY (workflow_id,task_id) REFERENCES wfc_scale.hub_task(workflow_id,id)
                    ON DELETE SET NULL (task_id) NOT VALID;
                """, db);
            await invalidate.ExecuteNonQueryAsync();
            await using var host = new Host(connection.ConnectionString, new Resolver(name));
            Assert.Contains("validated migrations 044 and 045",
                Assert.Throws<InvalidOperationException>(() => host.Map("TRUE")).Message);
        }
        finally
        {
            await using var drop = new NpgsqlCommand($"DROP DATABASE {name} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task NativeStartsAndClaimsWhileSequentialWorkRemainsUntouched()
    {
        if (!CutoverEnabled) return;
        var hub = "hub-isolation-" + Guid.NewGuid().ToString("N");
        var resolver = new Resolver(hub);
        await using var host = new Host(Database, resolver);
        host.Map("TRUE");
        await host.App.StartAsync();
        using var a = host.Client("processor-a");
        using var unauthorized = host.Client(DevToken);

        var remote = Definition(hub, "legacy", "remote");
        using var rawToken = await unauthorized.PostAsJsonAsync("/api/hub/definitions", remote);
        Assert.Equal(HttpStatusCode.Unauthorized, rawToken.StatusCode);
        using var denied = await a.PostAsJsonAsync("/api/hub/definitions", remote);
        Assert.Equal(HttpStatusCode.Conflict, denied.StatusCode);
        var definitions = host.App.Services.GetRequiredService<HubDefinitionStore>();
        Assert.Null(await definitions.GetAsync(hub, "legacy", 1, default));

        // The same definition remains supported by the development gateway.
        await using var dev = new Host(Database, null);
        dev.Map("FALSE");
        await dev.App.StartAsync();
        using var developer = dev.Client(DevToken);
        using var legacyRegistration = await developer.PostAsJsonAsync("/api/hub/definitions", remote);
        Assert.Equal(HttpStatusCode.Created, legacyRegistration.StatusCode);
        var legacyRequest = new HubWorkflowStartRequest(hub, "legacy", 1, Empty);
        using var legacyDenial = await a.PostAsJsonAsync("/api/hub/workflows", legacyRequest);
        Assert.Equal(HttpStatusCode.Conflict, legacyDenial.StatusCode);
        Assert.Equal((0L, 0L), await WorkCount(hub));
        using var legacyStart = await developer.PostAsJsonAsync("/api/hub/workflows", legacyRequest);
        var legacyWorkflow = await Started(legacyStart);

        var legacyClaim = new HubClaimRequest("worker", [hub], [new(hub, "__workflow__", 1)]);
        using var noClaim = await a.PostAsJsonAsync("/api/hub/workers/tasks:claim", legacyClaim);
        Assert.Equal(HttpStatusCode.Forbidden, noClaim.StatusCode);
        var legacyLease = Assert.Single(await Claim(developer, legacyClaim));
        using var noTransition = await a.PostAsJsonAsync($"/api/hub/workflows/{legacyWorkflow}/transitions",
            new HubTransitionRequest("worker", legacyLease.Epoch, 0, legacyLease.Id, "CompleteWorkflow"));
        Assert.Equal(HttpStatusCode.Forbidden, noTransition.StatusCode);

        // Compatibility activity work already on disk must also remain ready.
        await using var db = await OpenAsync(Database);
        var compatibilityActivity = Guid.NewGuid();
        var standaloneActivity = Guid.NewGuid();
        await using (var tasks = new NpgsqlCommand("""
            INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,workflow_step,payload)
            VALUES (@dependent,@hub,0,'activity',1,@workflow,0,'{}'),
                   (@standalone,@hub,0,'activity',1,@workflow,NULL,'{}');
            """, db))
        {
            tasks.Parameters.AddWithValue("dependent", compatibilityActivity);
            tasks.Parameters.AddWithValue("standalone", standaloneActivity);
            tasks.Parameters.AddWithValue("hub", hub);
            tasks.Parameters.AddWithValue("workflow", legacyWorkflow);
            await tasks.ExecuteNonQueryAsync();
        }
        var activities = new HubClaimRequest("worker", [hub], [new(hub, "activity", 1)]);
        Assert.Equal(standaloneActivity, Assert.Single(await Claim(a, activities)).Id);
        var status = await host.Store.GetAsync(compatibilityActivity, default);
        Assert.Equal("Ready", status!.State);
        Assert.Equal(0, status.Attempts);

        using var nativeDefinition = await a.PostAsJsonAsync("/api/hub/definitions", Definition(hub, "native", "native"));
        Assert.Equal(HttpStatusCode.Created, nativeDefinition.StatusCode);
        using var nativeStart = await a.PostAsJsonAsync("/api/hub/workflows", new HubWorkflowStartRequest(hub, "native", 1, Empty));
        var nativeWorkflow = await Started(nativeStart);
        var nativeClaim = new HubClaimRequest("worker", [hub], [new(hub, "__native_workflow__", 1)]);
        Assert.Equal(nativeWorkflow, Assert.Single(await Claim(a, nativeClaim)).WorkflowId);
    }

    [Fact]
    public async Task StartObservesDefinitionUpdateBeforePersistingWork()
    {
        if (!CutoverEnabled) return;
        var hub = "hub-definition-race-" + Guid.NewGuid().ToString("N");
        await using var host = new Host(Database, new Resolver(hub));
        host.Map("1");
        await host.App.StartAsync();
        using var client = host.Client("processor-a");
        using var registration = await client.PostAsJsonAsync("/api/hub/definitions", Definition(hub, "race", "native"));
        Assert.Equal(HttpStatusCode.Created, registration.StatusCode);

        await using var db = await OpenAsync(Database);
        await using var tx = await db.BeginTransactionAsync();
        await using var update = new NpgsqlCommand("""
            UPDATE wfc_scale.hub_definition SET metadata='{"executionMode":"remote"}'
            WHERE hub_id=@hub AND definition_id='race' AND version=1
            """, db, tx);
        update.Parameters.AddWithValue("hub", hub);
        Assert.Equal(1, await update.ExecuteNonQueryAsync());
        var start = client.PostAsJsonAsync("/api/hub/workflows", new HubWorkflowStartRequest(hub, "race", 1, Empty));
        await WaitForBlockedRequest(host, db.ProcessID);
        await tx.CommitAsync();
        using var response = await start;
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal((0L, 0L), await WorkCount(hub));
    }

    [Theory]
    [InlineData("native", "__native_workflow__", "native-runtime")]
    [InlineData("remote", "__workflow__", "runtime")]
    public async Task RuntimeDeniesExpiredOrTakenOverLeasesWithoutDisclosure(string mode, string taskType, string endpoint)
    {
        if (!CutoverEnabled) return;
        var hub = "hub-runtime-race-" + Guid.NewGuid().ToString("N");
        var resolver = new Resolver(hub);
        await using var host = new Host(Database, resolver);
        host.Map("TRUE");
        await host.App.StartAsync();
        using var a = host.Client("processor-a");
        using var b = host.Client("processor-b");
        using var otherHub = host.Client("other-hub");
        await using var db = await OpenAsync(Database);
        var workflow = Guid.NewGuid();
        var task = Guid.NewGuid();
        await using (var seed = new NpgsqlCommand("""
            INSERT INTO wfc_scale.hub_workflow(id,hub_id,definition_id,definition_version,partition_id,input_json,step_count,execution_mode)
            VALUES (@workflow,@hub,'race',1,0,'{"secret":"original"}',1,@mode);
            INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload,state,owner,epoch,lease_until)
            VALUES (@task,@hub,0,@type,1,@workflow,'{}',1,@worker,1,clock_timestamp()+interval '45 seconds');
            """, db))
        {
            seed.Parameters.AddWithValue("workflow", workflow);
            seed.Parameters.AddWithValue("hub", hub);
            seed.Parameters.AddWithValue("mode", mode);
            seed.Parameters.AddWithValue("task", task);
            seed.Parameters.AddWithValue("type", taskType);
            seed.Parameters.AddWithValue("worker", resolver.Resolve("processor-a")!.BindWorker("same-worker"));
            await seed.ExecuteNonQueryAsync();
        }
        var url = $"/api/hub/workflows/{workflow}/{endpoint}";
        if (mode == "native")
        {
            await using var inbox = new NpgsqlCommand("""
                INSERT INTO wfc_scale.hub_native_inbox(workflow_id,pointer_id,kind,source_key,payload)
                VALUES (@workflow,'pointer','event','old','{"message":"old"}');
                """, db);
            inbox.Parameters.AddWithValue("workflow", workflow);
            await inbox.ExecuteNonQueryAsync();
            var original = (await a.GetFromJsonAsync<HubNativeRuntime>(url))!;
            Assert.Equal("old", Assert.Single(original.Inbox).Payload.GetProperty("message").GetString());
            Assert.Equal(0, original.Revision);
        }
        Assert.Contains("original", await a.GetStringAsync(url));
        await Missing(b, url);
        await Missing(otherHub, url);
        await Missing(a, $"/api/hub/workflows/{Guid.NewGuid()}/{endpoint}");

        await using (var tx = await db.BeginTransactionAsync())
        {
            await using var renew = new NpgsqlCommand("""
                UPDATE wfc_scale.hub_task SET lease_until=clock_timestamp()+interval '45 seconds' WHERE id=@task
                """, db, tx);
            renew.Parameters.AddWithValue("task", task);
            await renew.ExecuteNonQueryAsync();
            var read = a.GetStringAsync(url);
            await WaitForBlockedRequest(host, db.ProcessID);
            await tx.CommitAsync();
            Assert.Contains("original", await read);
        }

        await using (var tx = await db.BeginTransactionAsync())
        {
            await using var takeover = new NpgsqlCommand("""
                UPDATE wfc_scale.hub_task SET owner=@worker,epoch=epoch+1 WHERE id=@task;
                UPDATE wfc_scale.hub_workflow SET revision=revision+1,input_json='{"secret":"changed"}'
                WHERE id=@workflow;
                """, db, tx);
            takeover.Parameters.AddWithValue("worker", resolver.Resolve("processor-b")!.BindWorker("same-worker"));
            takeover.Parameters.AddWithValue("task", task);
            takeover.Parameters.AddWithValue("workflow", workflow);
            await takeover.ExecuteNonQueryAsync();
            if (mode == "native")
            {
                await using var inbox = new NpgsqlCommand("""
                    UPDATE wfc_scale.hub_native_inbox SET consumed=true WHERE workflow_id=@workflow;
                    INSERT INTO wfc_scale.hub_native_inbox(workflow_id,pointer_id,kind,source_key,payload)
                    VALUES (@workflow,'pointer','event','new','{"message":"new"}');
                    """, db, tx);
                inbox.Parameters.AddWithValue("workflow", workflow);
                await inbox.ExecuteNonQueryAsync();
            }
            var read = Missing(a, url);
            await WaitForBlockedRequest(host, db.ProcessID);
            await tx.CommitAsync();
            await read;
        }
        Assert.Contains("changed", await b.GetStringAsync(url));
        if (mode == "native")
        {
            var changed = (await b.GetFromJsonAsync<HubNativeRuntime>(url))!;
            Assert.Equal("new", Assert.Single(changed.Inbox).Payload.GetProperty("message").GetString());
            Assert.Equal(1, changed.Revision);
        }
        await using var expire = new NpgsqlCommand(
            "UPDATE wfc_scale.hub_task SET lease_until=clock_timestamp() WHERE id=@task", db);
        expire.Parameters.AddWithValue("task", task);
        await expire.ExecuteNonQueryAsync();
        await Missing(b, url);
    }

    private static HubDefinitionRegistration Definition(string hub, string id, string mode) =>
        new(hub, id, 1, 1, 1, JsonSerializer.SerializeToElement(new { executionMode = mode }));

    private static async Task<Guid> Started(HttpResponseMessage response)
    {
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("workflowId").GetGuid();
    }

    private static async Task<HubLeasedTask[]> Claim(HttpClient client, HubClaimRequest request)
    {
        using var response = await client.PostAsJsonAsync("/api/hub/workers/tasks:claim", request);
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<HubLeasedTask[]>())!;
    }

    private static async Task Missing(HttpClient client, string url)
    {
        using var response = await client.GetAsync(url);
        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Empty(await response.Content.ReadAsStringAsync());
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString)
    {
        var db = new NpgsqlConnection(connectionString);
        await db.OpenAsync();
        return db;
    }

    private static async Task<(long Workflows, long Tasks)> WorkCount(string hub)
    {
        await using var db = await OpenAsync(Database);
        await using var count = new NpgsqlCommand("""
            SELECT (SELECT count(*) FROM wfc_scale.hub_workflow WHERE hub_id=@hub),
                   (SELECT count(*) FROM wfc_scale.hub_task WHERE hub_id=@hub)
            """, db);
        count.Parameters.AddWithValue("hub", hub);
        await using var reader = await count.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task WaitForBlockedRequest(Host host, int blocker)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = await OpenAsync(Database);
        await using var wait = new NpgsqlCommand("""
            SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE application_name=@app AND @blocker=ANY(pg_blocking_pids(pid)))
            """, observer);
        wait.Parameters.AddWithValue("app", host.Name);
        wait.Parameters.AddWithValue("blocker", blocker);
        while (await wait.ExecuteScalarAsync(timeout.Token) is not true)
            await Task.Delay(25, timeout.Token);
    }

    private static string ReadMigration(string file, [CallerFilePath] string source = "") =>
        File.ReadAllText(Path.Combine(Path.GetDirectoryName(source)!, "..", "..", "sql", file + ".sql"));

    private sealed class Resolver(string hub) : IHubAccessContextResolver
    {
        public HubAccessContext? Resolve(string token) => token switch
        {
            "processor-a" or "processor-b" => new(token, [
                (hub, HubPermissions.WorkflowStart), (hub, HubPermissions.WorkflowRuntime),
                (hub, HubPermissions.WorkflowCommit), (hub, HubPermissions.DefinitionRegister),
                (hub, HubPermissions.TaskClaim)]),
            "other-hub" => new(token, [(hub + "-other", HubPermissions.WorkflowRuntime)]),
            _ => null
        };

        public ValueTask<HubAccessContext?> ResolveAsync(HttpContext context, CancellationToken ct) =>
            ValueTask.FromResult(Resolve(context.Request.Headers.Authorization.ToString().Replace("Bearer ", "")));
    }

    private sealed class Host : IAsyncDisposable
    {
        public string Name { get; } = "isolation-gateway-" + Guid.NewGuid().ToString("N");
        public WebApplication App { get; }
        public HubTaskStore Store => App.Services.GetRequiredService<HubTaskStore>();

        public Host(string database, Resolver? resolver)
        {
            var builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            builder.Services.AddHubGateway(new NpgsqlConnectionStringBuilder(database) { ApplicationName = Name }.ConnectionString);
            builder.Services.RemoveAll<IHostedService>();
            if (resolver is not null)
                builder.Services.AddSingleton<IHubAccessContextResolver>(resolver);
            App = builder.Build();
        }

        public void Map(string? flag)
        {
            const string flagName = "WFC_HUB_TENANT_ISOLATION_ENABLED";
            const string tokenName = "WFC_HUB_AUTH_TOKEN";
            var oldFlag = Environment.GetEnvironmentVariable(flagName);
            var oldToken = Environment.GetEnvironmentVariable(tokenName);
            try
            {
                Environment.SetEnvironmentVariable(flagName, flag);
                Environment.SetEnvironmentVariable(tokenName, DevToken);
                App.MapHubGateway();
            }
            finally
            {
                Environment.SetEnvironmentVariable(flagName, oldFlag);
                Environment.SetEnvironmentVariable(tokenName, oldToken);
            }
        }

        public HttpClient Client(string token) => new()
        {
            BaseAddress = new Uri(App.Urls.Single()),
            DefaultRequestHeaders = { Authorization = new AuthenticationHeaderValue("Bearer", token) },
            Timeout = TimeSpan.FromSeconds(15)
        };

        public async ValueTask DisposeAsync()
        {
            var store = Store;
            await App.DisposeAsync();
            await store.DisposeAsync();
        }
    }
}

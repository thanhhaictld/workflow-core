using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubWorkflowCompletionRoutingTests
{
    [Theory]
    [InlineData("true")]
    [InlineData("false")]
    public async Task RejectedActivityCompletionPreservesProcessorLease(string fastPath)
    {
        var database = Environment.GetEnvironmentVariable("WFC_TEST_PG")
            ?? throw new InvalidOperationException("WFC_TEST_PG is required");
        const string tokenName = "WFC_HUB_AUTH_TOKEN";
        const string flag = "WFC_HUB_COMPLETION_FAST_PATH_ENABLED";
        var previousToken = Environment.GetEnvironmentVariable(tokenName);
        var previousFlag = Environment.GetEnvironmentVariable(flag);
        var token = Guid.NewGuid().ToString("N");
        try
        {
            Environment.SetEnvironmentVariable(tokenName, token);
            Environment.SetEnvironmentVariable(flag, fastPath);
            var builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            builder.Services.AddHubGateway(database);
            // AddHubGateway registers the existing store instance. Its owner disposes it.
            await using var store = (HubTaskStore)builder.Services.Single(
                d => d.ServiceType == typeof(HubTaskStore)).ImplementationInstance!;
            await using var app = builder.Build();
            app.MapHubGateway();
            await app.StartAsync();
            using var client = new HttpClient { BaseAddress = new Uri(app.Urls.Single() + "/api/hub/") };
            client.DefaultRequestHeaders.Authorization = new("Bearer", token);
            var definitions = app.Services.GetRequiredService<HubDefinitionStore>();
            var workflows = app.Services.GetRequiredService<HubRemoteWorkflowStore>();
            var empty = JsonSerializer.SerializeToElement(new { });
            var hub = "routing-" + Guid.NewGuid().ToString("N");

            async Task<HubLeasedTask> Claim(string kind) =>
                Assert.Single(await store.ClaimAsync("processor", [hub], [new(hub, kind, 1)],
                    1, TimeSpan.FromSeconds(45), default));

            foreach (var mode in new[] { "native", "remote" })
            {
                await definitions.RegisterAsync(new(hub, mode, 1, 1, 1,
                    JsonSerializer.SerializeToElement(new { executionMode = mode })), default);
                var id = await workflows.StartAsync(new(hub, mode, 1, empty), default);
                var task = await Claim(mode == "native" ? "__native_workflow__" : "__workflow__");
                var completion = new HubTaskResultRequest("processor", task.Epoch, empty);
                using var wrong = await client.PostAsJsonAsync($"tasks/{task.Id}/complete", completion);
                Assert.Equal(HttpStatusCode.Conflict, wrong.StatusCode);
                using var correct = mode == "native"
                    ? await client.PostAsJsonAsync($"workflows/{id}/native-commits",
                        new HubNativeCommit(1, "processor", task.Epoch, 0, task.Id, empty,
                            "Complete", false, null, [], [], [], []))
                    : await client.PostAsJsonAsync($"workflows/{id}/transitions",
                        new HubTransitionRequest("processor", task.Epoch, 0, task.Id,
                            "ScheduleTimer", TimerKey: "review", DelayMilliseconds: 60000));
                correct.EnsureSuccessStatusCode();
                Assert.Equal(1, (await correct.Content.ReadFromJsonAsync<HubTransitionResult>())!.Revision);
            }

            await store.EnqueueAsync(new(hub, "ordinary", 1, 1), "{}", null, null, default);
            var activity = await Claim("ordinary");
            for (var i = 0; i < 2; i++)
            {
                using var accepted = await client.PostAsJsonAsync($"tasks/{activity.Id}/complete",
                    new HubTaskResultRequest("processor", activity.Epoch, empty));
                Assert.Equal(HttpStatusCode.NoContent, accepted.StatusCode);
            }
            await app.StopAsync();
        }
        finally
        {
            Environment.SetEnvironmentVariable(tokenName, previousToken);
            Environment.SetEnvironmentVariable(flag, previousFlag);
        }
    }
}

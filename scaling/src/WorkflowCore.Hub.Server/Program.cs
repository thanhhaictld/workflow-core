using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using WorkflowCore.Hub.Telemetry;
using WorkflowCore.Hub.Scheduling;

// Standalone Hub storage/dispatcher deployment. This process never registers
// or executes Workflow Core C# workflow definitions.
var builder = WebApplication.CreateBuilder(args);
var grpcExperiment=Environment.GetEnvironmentVariable("WFC_HUB_TRANSPORT")=="grpc";
if(grpcExperiment)
{
    // Dedicated cleartext HTTP/2 listener for the disposable Compose lab.
    // Keep the existing HTTP/1.1 API, health checks and monitor intact.
    builder.WebHost.ConfigureKestrel(k =>
    {
        k.ListenAnyIP(5100, o=>o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http1);
        k.ListenAnyIP(5101, o=>o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http2);
    });
    builder.Services.AddGrpc(o=>{o.MaxReceiveMessageSize=8*1024*1024;o.MaxSendMessageSize=8*1024*1024;});
}
var connectionString = builder.Configuration.GetConnectionString("Workflow")
    ?? Environment.GetEnvironmentVariable("WFC_PG")
    ?? throw new InvalidOperationException("Standalone Hub requires WFC_PG");
builder.Services.AddWorkflowHubOpenTelemetry("workflow-hub", httpServer: true, enableProcessCpuSampling: true);
builder.Services.AddHubGateway(connectionString);
builder.Services.AddHubScheduling(builder.Configuration.GetSection("WorkflowHub:Scheduler"));
var app = builder.Build();
app.MapHubGateway();
if(grpcExperiment)app.MapGrpcService<HubGrpcWorkerService>();
app.MapGet("/health/live", () => Results.Ok(new { status = "live" }));
app.MapGet("/health/ready", async (HubTaskStore store, CancellationToken ct) =>
{
    try
    {
        await store.PingAsync(ct);
        return Results.Ok(new { status = "ready" });
    }
    catch { return Results.StatusCode(503); }
});
app.Run();

using Microsoft.EntityFrameworkCore;
using WorkflowCore.Interface;
using WorkflowCore.Persistence.PostgreSQL;
using WorkflowCore.Scaling.PostgreSQL;
using WorkflowCore.Scaling.Api;
using WorkflowCore.Hub.Gateway;
using WorkflowCore.Hub.Management;
using WorkflowCore.Hub.Telemetry;
using WorkflowCore.Scaling.Samples;

var builder = WebApplication.CreateBuilder(args);
if (Environment.GetEnvironmentVariable("WFC_MONITOR_ONLY") == "true")
{
    var monitor = builder.Build();
    monitor.UseMonitorRouting();
    monitor.MapMonitorEndpoints();
    monitor.UseMonitorSpa();
    monitor.Run();
    return;
}
var connectionString = builder.Configuration.GetConnectionString("Workflow")
    ?? Environment.GetEnvironmentVariable("WFC_PG")
    ?? throw new InvalidOperationException("Set ConnectionStrings:Workflow or WFC_PG");

// Makefile bootstrap runs EF migrations without starting the hosted work pump.
// This path has no HTTP listeners and performs no workflow execution.
if (Environment.GetEnvironmentVariable("WFC_MIGRATE_ONLY") == "1")
{
    await using var migrationDb = new PostgresContext(connectionString, "wfc");
    await migrationDb.Database.MigrateAsync();
    return;
}

builder.Services.AddWorkflowHubOpenTelemetry("workflow-core-api", httpServer: true);
builder.Services.AddDistributedWorkflowCore(connectionString, options =>
{
    options.Concurrency = int.TryParse(Environment.GetEnvironmentVariable("WORKERS"), out var workers)
        ? Math.Max(1, workers) : 16;
    // Run 'Worker' separately in the PowerShell sample harness; existing
    // stand-alone API behavior retains its embedded worker by default.
    options.StartWorker = Environment.GetEnvironmentVariable("WFC_EMBEDDED_WORKER") != "false";
});
builder.Services.AddBenchmarkProvisionDemo();
builder.Services.AddTenantOnboardingDemo();
if (Environment.GetEnvironmentVariable("WFC_HUB_ENABLED") == "true")
    builder.Services.AddHubGateway(connectionString);
builder.Services.AddHubManagement(connectionString);
var app = builder.Build();
app.UseMonitorRouting();
app.MapMonitorEndpoints();
if (Environment.GetEnvironmentVariable("WFC_HUB_ENABLED") == "true")
    app.MapHubGateway();

// The old workflow host is used for definition registration ONLY.
// Do not call host.Start(): the v2 runtime owns every scheduler and consumer.
app.Services.GetRequiredService<IWorkflowHost>().RegisterBenchmarkProvisionDemo();
app.Services.GetRequiredService<IWorkflowHost>().RegisterTenantOnboardingDemo();

// Archive descriptive metadata from code-first definitions. This is a
// best-effort review projection, NOT the runtime registry or a deployment gate.
var catalog = app.Services.GetRequiredService<DefinitionCatalog>();
try
{
    await catalog.ReconcileAsync(app.Services.GetRequiredService<IWorkflowRegistry>()
        .GetAllDefinitions(), CancellationToken.None);
}
catch (Exception error)
{
    app.Logger.LogWarning(error, "Workflow metadata capture failed; execution remains code-first");
}
var managementWritesEnabled = Environment.GetEnvironmentVariable("WFC_ENABLE_MANAGEMENT_WRITES") == "true";
app.MapLocalWorkflowsEndpoints(connectionString);
app.MapEventsEndpoints();
app.MapRuntimeMonitorEndpoints(connectionString);
app.MapDefinitionCatalogEndpoints();
app.MapWorkflowManagementEndpoints(connectionString, managementWritesEnabled);
app.MapReadinessEndpoints();

app.UseMonitorSpa();
app.Run();

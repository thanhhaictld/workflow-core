using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Scaling.Worker;
using WorkflowCore.Hub.Telemetry;
using WorkflowCore.RemoteExecution.Legacy;

// Compatibility Hub activity worker only; direct database execution is retired.
if (!string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("WFC_HUB_URL")))
{
    var remote = Host.CreateApplicationBuilder(args);
    remote.Services.AddWorkflowHubOpenTelemetry("workflow-hub-worker", enableProcessCpuSampling: true);
    remote.Services.AddSingleton<IHubActivityHandler, ValidateTenantHandler>();
    remote.Services.AddSingleton<IHubActivityHandler, ProvisionTenantHandler>();
    remote.Services.AddSingleton<IHubActivityHandler, SendWelcomeHandler>();
    remote.Services.AddSingleton<IHubActivityHandler, RestoreDatabaseHandler>();
    remote.Services.AddSingleton<IHubActivityHandler, CapturePaymentHandler>();
    remote.Services.AddHostedService<HubRemoteWorker>();
    await remote.Build().RunAsync();
    return;
}

throw new InvalidOperationException("Set WFC_HUB_URL; the direct PostgreSQL worker has been retired. Use the native Provisioner for new workflows.");

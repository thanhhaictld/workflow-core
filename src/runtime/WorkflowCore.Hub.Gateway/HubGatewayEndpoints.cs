using System.Security.Cryptography;
using System.Text;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>
/// Development Hub gateway. Worker access requires a bearer secret. Production
/// requires OIDC/mTLS, scoped hub authorization, network isolation and audit.
/// </summary>
public static class HubGatewayEndpoints
{
    public static IServiceCollection AddHubGateway(
        this IServiceCollection services, string connectionString)
    {
        var maxConnections = int.TryParse(Environment.GetEnvironmentVariable("WFC_HUB_DB_POOL"), out var max)
            ? Math.Clamp(max, 1, 100) : 12;
        services.AddSingleton(new HubTaskStore(connectionString, maxConnections));
        services.AddSingleton<HubMatchingLeaseStore>();
        services.AddSingleton<HubMatchingPartitionLeaseStore>();
        services.AddSingleton<HubMatchingOwnership>();
        services.AddHostedService(sp => sp.GetRequiredService<HubMatchingOwnership>());
        services.AddSingleton<HubCandidateAcquisition>();
        services.AddHostedService(sp => sp.GetRequiredService<HubCandidateAcquisition>());
        services.AddSingleton<HubTaskMatcher>();
        services.AddSingleton<HubPushSessions>();
        services.AddSingleton<HubMultiplexedPush>();
        services.AddSingleton<HubConnectivityRouter>();
        if(HubConnectivityRouter.Enabled)
            services.AddHostedService(sp=>sp.GetRequiredService<HubConnectivityRouter>());
        // Generic infrastructure only: all business metadata is published
        // by independent processor/provisioner hosts through authenticated REST.
        // The empty in-memory registries retain the pre-existing inline-chain
        // API for compatibility with explicit integration-test registrations.
        services.AddSingleton(new HubTaskRouteRegistry());
        services.AddSingleton(new HubWorkflowRegistry());
        services.AddSingleton<HubDefinitionStore>();
        services.AddSingleton<HubRemoteWorkflowStore>();
        services.AddSingleton<HubNativeWorkflowStore>();
        services.AddSingleton<HubWorkflowStore>();
        services.AddSingleton<HubOperationsStore>();
        services.AddSingleton<HubReadinessBroadcaster>();
        services.AddHostedService(sp => sp.GetRequiredService<HubReadinessBroadcaster>());
        if (Environment.GetEnvironmentVariable("WFC_HUB_OUTBOX_ENABLED") is "true" or "1" or "True")
            services.AddHostedService<PostgresHubNotificationDispatcher>();
        // Each Gateway pod holds one dedicated LISTEN session. The existing
        // PostgreSQL sweep remains authoritative if hints are lost or disabled.
        if (PostgresHubNotificationListener.Enabled)
            services.AddHostedService(sp => new PostgresHubNotificationListener(
                Environment.GetEnvironmentVariable("WFC_HUB_PG_NOTIFY_CONNECTION") ?? connectionString,
                sp.GetRequiredService<HubReadinessBroadcaster>(),
                sp.GetRequiredService<ILogger<PostgresHubNotificationListener>>()));
        // Benchmark control: omit periodic diagnostics and operations-history SQL,
        // while retaining request/execution metrics and OTEL export.
        var samplerFlag = Environment.GetEnvironmentVariable("WFC_HUB_METRICS_SAMPLER_ENABLED");
        if (samplerFlag != "0" && !string.Equals(samplerFlag, "false", StringComparison.OrdinalIgnoreCase))
            services.AddHostedService<HubMetricsSampler>();
        return services;
    }

    public static WebApplication MapHubGateway(this WebApplication app)
    {
        var token = Environment.GetEnvironmentVariable("WFC_HUB_AUTH_TOKEN");
        if (string.IsNullOrWhiteSpace(token) || token.Length < 24)
            throw new InvalidOperationException(
                "WFC_HUB_ENABLED requires WFC_HUB_AUTH_TOKEN with at least 24 characters.");

        var routes = app.MapGroup("/api/hub");
        routes.AddEndpointFilter(async (context, next) =>
        {
            var authorization = context.HttpContext.Request.Headers.Authorization.ToString();
            var candidate = authorization.StartsWith("Bearer ", StringComparison.Ordinal)
                ? authorization["Bearer ".Length..] : "";
            var publicWorkerListener = HubConnectivityRouter.Enabled && context.HttpContext.Connection.LocalPort == 5102;
            var expectedToken = publicWorkerListener
                ? Environment.GetEnvironmentVariable("WFC_HUB_WORKER_TOKEN") ?? "" : token;
            var expectedBytes = Encoding.UTF8.GetBytes(expectedToken);
            var actualBytes = Encoding.UTF8.GetBytes(candidate);
            if (expectedBytes.Length<24 || actualBytes.Length != expectedBytes.Length ||
                !CryptographicOperations.FixedTimeEquals(actualBytes, expectedBytes))
                return Results.Unauthorized();
            return await next(context);
        });

        routes.MapRegistrations();
        routes.MapOperations();
        routes.MapWorkflows();
        routes.MapTasks();
        routes.MapWorkers();
        routes.MapMatching();
        routes.MapReadiness();
        return app;
    }
}

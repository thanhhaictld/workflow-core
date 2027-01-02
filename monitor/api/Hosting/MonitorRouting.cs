namespace WorkflowCore.Monitor.Api;

internal static class MonitorRouting
{
    public static void UseMonitorRouting(this WebApplication app)
    {
        app.Use(async (context, next) =>
        {
            if (context.Request.Path.StartsWithSegments("/backend", out var rest))
                context.Request.Path = "/api" + rest;
            await next();
        });
        app.UseRouting();
    }
}

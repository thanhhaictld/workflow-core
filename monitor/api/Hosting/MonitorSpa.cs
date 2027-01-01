using Microsoft.Extensions.FileProviders;

namespace WorkflowCore.Scaling.Api;

internal static class MonitorSpa
{
    public static void UseMonitorSpa(this WebApplication app)
    {
        var published = Path.Combine(app.Environment.ContentRootPath, "wwwroot");
        var local = Path.GetFullPath(Path.Combine(app.Environment.ContentRootPath, "..", "dist"));
        var root = File.Exists(Path.Combine(published, "index.html")) ? published : local;
        app.MapFallback("/api/{**path}", () => Results.NotFound());
        if (!Directory.Exists(root)) return;
        var files = new PhysicalFileProvider(root);
        app.UseStaticFiles(new StaticFileOptions { FileProvider = files });
        async Task SendSpa(HttpContext context)
        {
            context.Response.ContentType = "text/html; charset=utf-8";
            await context.Response.SendFileAsync(Path.Combine(root, "index.html"));
        }
        // Definition IDs may contain dots, which the default non-file fallback excludes.
        app.MapFallback("/definitions/hub/{hub}/{id}", SendSpa);
        app.MapFallback(SendSpa);
    }

}

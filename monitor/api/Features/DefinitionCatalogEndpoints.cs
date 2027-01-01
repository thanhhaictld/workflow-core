using WorkflowCore.Hub.Management;

namespace WorkflowCore.Scaling.Api;

// Code-first definitions expose read-only metadata; they do not change the runtime registry.
internal static class DefinitionCatalogEndpoints
{
    public static void MapDefinitionCatalogEndpoints(this WebApplication app)
    {
        app.MapGet("/api/definitions", ListDefinitions);
        app.MapGet("/api/definitions/{id}/versions", ListVersions);
        app.MapGet("/api/definitions/{id}/versions/{version:int}", GetVersion);
        app.MapGet("/api/definitions/{id}/diff", CompareVersions);

        async Task<IResult> ListDefinitions(
            DefinitionCatalog catalog, CancellationToken ct) => Results.Ok(new
            {
                versions = await catalog.ListAsync(null, ct)
            });

        async Task<IResult> ListVersions(
            string id, DefinitionCatalog catalog, CancellationToken ct)
        {
            var versions = await catalog.ListAsync(id, ct);
            return versions.Count == 0 ? Results.NotFound() : Results.Ok(versions);
        }

        async Task<IResult> GetVersion(
            string id, int version, DefinitionCatalog catalog, CancellationToken ct)
        {
            if (version < 1) return Results.BadRequest();
            var item = await catalog.GetAsync(id, version, ct);
            return item is null ? Results.NotFound() : Results.Ok(item);
        }

        async Task<IResult> CompareVersions(
            string id, int from, int to, DefinitionCatalog catalog, CancellationToken ct)
        {
            if (from < 1 || to < 1 || from == to)
                return Results.BadRequest(new { error = "Select two distinct positive versions" });
            var diff = await catalog.CompareAsync(id, from, to, ct);
            return diff is null ? Results.NotFound() : Results.Ok(diff);
        }
    }
}

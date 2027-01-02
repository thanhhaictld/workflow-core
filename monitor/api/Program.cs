using WorkflowCore.Monitor.Api;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.UseMonitorRouting();
app.MapMonitorEndpoints();
app.MapReadinessEndpoints();
app.UseMonitorSpa();

app.Run();

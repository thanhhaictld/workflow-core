using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Gateway;
using WorkflowCore.Hub.Telemetry;
using WorkflowCore.Hub.Scheduling;

// Standalone Hub storage/dispatcher deployment. This process never registers
// or executes Workflow Core C# workflow definitions.
var builder = WebApplication.CreateBuilder(args);
var grpcExperiment=Environment.GetEnvironmentVariable("WFC_HUB_TRANSPORT")=="grpc";
var distributed=Environment.GetEnvironmentVariable("WFC_HUB_CONNECTIVITY_MODE")=="distributed";
if(distributed&&!grpcExperiment)throw new InvalidOperationException("Distributed connectivity requires gRPC");
if(grpcExperiment)
{
    // Dedicated cleartext HTTP/2 listener for the disposable Compose lab.
    // Keep the existing HTTP/1.1 API, health checks and monitor intact.
    builder.WebHost.ConfigureKestrel(k =>
    {
        k.ListenAnyIP(5100, o=>o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http1);
        k.ListenAnyIP(5101, o=>o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http2);
        if(distributed)
        {
            var server=X509CertificateLoader.LoadPkcs12FromFile(
                Environment.GetEnvironmentVariable("WFC_HUB_PUBLIC_CERT")??throw new InvalidOperationException("Public TLS certificate required"),
                Environment.GetEnvironmentVariable("WFC_HUB_PUBLIC_CERT_PASSWORD"));
            var root=X509CertificateLoader.LoadCertificateFromFile(
                Environment.GetEnvironmentVariable("WFC_HUB_PUBLIC_CLIENT_CA")??throw new InvalidOperationException("Worker CA required"));
            var workerToken=Environment.GetEnvironmentVariable("WFC_HUB_WORKER_TOKEN");
            var peerToken=Environment.GetEnvironmentVariable("WFC_HUB_PEER_TOKEN");
            if(string.IsNullOrEmpty(workerToken)||workerToken.Length<24||string.IsNullOrEmpty(peerToken)||peerToken.Length<24||
                workerToken==peerToken||workerToken==Environment.GetEnvironmentVariable("WFC_HUB_AUTH_TOKEN"))
                throw new InvalidOperationException("Distinct worker and peer credentials required");
            var peerCert=X509CertificateLoader.LoadPkcs12FromFile(
                Environment.GetEnvironmentVariable("WFC_HUB_PEER_CERT")??throw new InvalidOperationException("Peer certificate required"),
                Environment.GetEnvironmentVariable("WFC_HUB_PEER_CERT_PASSWORD"));
            var peerRoot=X509CertificateLoader.LoadCertificateFromFile(
                Environment.GetEnvironmentVariable("WFC_HUB_PEER_CA")??throw new InvalidOperationException("Peer CA required"));
            k.ListenAnyIP(5103,o=>
            {
                o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http2;
                o.UseHttps(tls=>
                {
                    tls.ServerCertificate=peerCert;
                    tls.ClientCertificateMode=ClientCertificateMode.RequireCertificate;
                    tls.ClientCertificateValidation=(cert,_,_)=>{
                        using var chain=new X509Chain();
                        chain.ChainPolicy.TrustMode=X509ChainTrustMode.CustomRootTrust;
                        chain.ChainPolicy.CustomTrustStore.Add(peerRoot);
                        chain.ChainPolicy.RevocationMode=X509RevocationMode.NoCheck;
                        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2"));
                        return chain.Build(cert);
                    };
                });
            });
            k.ListenAnyIP(5102,o=>
            {
                o.Protocols=Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http1AndHttp2;
                o.UseHttps(tls=>
                {
                    tls.ServerCertificate=server;
                    tls.ClientCertificateMode=ClientCertificateMode.RequireCertificate;
                    tls.ClientCertificateValidation=(cert,_,_)=>{
                        using var chain=new X509Chain();
                        chain.ChainPolicy.TrustMode=X509ChainTrustMode.CustomRootTrust;
                        chain.ChainPolicy.CustomTrustStore.Add(root);
                        chain.ChainPolicy.RevocationMode=X509RevocationMode.NoCheck;
                        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2"));
                        return chain.Build(cert);
                    };
                });
            });
        }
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
// The public worker listener is an explicit allowlist, never the management
// API or internal matching RPC. Worker credentials differ from admin/peer.
if(distributed)app.Use(async(context,next)=>
{
    if(context.Connection.LocalPort==5103 &&
        context.Request.Path.Value!="/workflow.worker.v1.MatchingPeer/Invoke")
    {context.Response.StatusCode=404;return;}
    if(context.Connection.LocalPort==5102)
    {
        var path=context.Request.Path.Value??"";
        var method=context.Request.Method;
        var allowed=path is "/workflow.worker.v1.WorkerTransport/Control" or "/workflow.worker.v1.WorkerTransport/Execution" or
            "/workflow.worker.v2.WorkerTransport/Control" or "/workflow.worker.v2.WorkerTransport/Execution" ||
            method=="POST"&&(path is "/api/hub/definitions" or "/api/hub/activity-registrations" or
                "/api/hub/workers/multiplexed-push/retired" or "/api/hub/tasks/direct-continuation/retired" ||
                System.Text.RegularExpressions.Regex.IsMatch(path,@"^/api/hub/(tasks/[0-9a-fA-F-]{36}/(heartbeat|complete|fail)|workflows/[0-9a-fA-F-]{36}/(native-commits|transitions))$")) ||
            method=="GET"&&System.Text.RegularExpressions.Regex.IsMatch(path,@"^/api/hub/workflows/[0-9a-fA-F-]{36}/(native-runtime|runtime)$");
        if(!allowed){context.Response.StatusCode=404;return;}
    }
    await next(context);
});
app.MapHubGateway();
if(grpcExperiment)app.MapGrpcService<HubGrpcWorkerService>();
if(distributed)
{
    app.MapGrpcService<HubMatchingPeerService>();
    app.MapGrpcService<HubGrpcWorkerV2Service>();
}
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

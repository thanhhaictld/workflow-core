using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Client;
using WorkflowCore.RemoteExecution;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubWorkerHeartbeatTests
{
    [Theory]
    [InlineData(503)]
    [InlineData(429)]
    [InlineData(408)]
    public async Task TransientHeartbeatFailureDoesNotCancelExecution(int status)
    {
        var calls=0;
        var renewed=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var app=CreateApp();
        app.MapPost("/api/hub/tasks/{id}/heartbeat", () =>
        {
            if(Interlocked.Increment(ref calls)==1)return Results.StatusCode(status);
            renewed.TrySetResult();
            return Results.NoContent();
        });
        app.MapPost("/api/hub/tasks/{id}/complete",()=>Results.NoContent());
        await app.StartAsync();
        using var client=new HubRestClient(app.Urls.Single(),"processor-test-with-at-least-24-characters");
        using var timeout=new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var worker=new TestWorker(client,renewed.Task);
        Assert.True(await worker.Run(Lease(30),"worker",timeout.Token));
        Assert.True(calls>=2);
    }

    [Theory]
    [InlineData(409,30)]
    [InlineData(503,12)]
    public async Task LostOrUnconfirmedExpiredLeaseCancelsExecution(int status,int leaseSeconds)
    {
        var calls=0;
        await using var app=CreateApp();
        app.MapPost("/api/hub/tasks/{id}/heartbeat", () =>
        {
            Interlocked.Increment(ref calls);
            return Results.StatusCode(status);
        });
        await app.StartAsync();
        using var client=new HubRestClient(app.Urls.Single(),"processor-test-with-at-least-24-characters");
        using var timeout=new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var worker=new TestWorker(client,new TaskCompletionSource().Task);
        Assert.False(await worker.Run(Lease(leaseSeconds),"worker",timeout.Token));
        Assert.True(worker.Cancelled);
        Assert.True(calls>=1);
        Assert.False(timeout.IsCancellationRequested);
    }

    private static WebApplication CreateApp()
    {
        var builder=WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        return builder.Build();
    }

    private static HubLeasedTask Lease(int seconds)=>new(Guid.NewGuid(),"work",0,"count",2,
        Guid.NewGuid(),JsonSerializer.SerializeToElement(new {}),1,1,DateTime.UtcNow.AddSeconds(seconds));

    private sealed class TestWorker(HubRestClient client,Task release)
        : HubRuntimeWorker(client,NullLogger.Instance,HubPushTaskKind.Activity,[])
    {
        public bool Cancelled {get;private set;}
        protected override async Task<object> Execute(HubLeasedTask task,string owner,CancellationToken ct,HubGrpcSession? grpc)
        {
            try {await release.WaitAsync(ct);}
            catch(OperationCanceledException){Cancelled=true;throw;}
            return new HubTaskResultRequest(owner,task.Epoch,JsonSerializer.SerializeToElement(new {}));
        }
        protected override string ResultPath(HubLeasedTask task)=>$"api/hub/tasks/{task.Id}/complete";
    }
}

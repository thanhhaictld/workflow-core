using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Grpc.Core;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Grpc;

namespace WorkflowCore.Hub.Gateway;

// The two transport streams bind to the SAME in-memory Hub session.
// Durable leases, capability checks and matching admission remain in the existing
// HubMultiplexedPush and HubNativeWorkflowStore implementations.
public sealed class HubGrpcWorkerService(IServiceProvider services) : WorkerTransport.WorkerTransportBase
{
    private HubMultiplexedPush Push => services.GetRequiredService<HubMultiplexedPush>();
    private HubConnectivityRouter Router => Get<HubConnectivityRouter>();
    private T Get<T>() where T:notnull => services.GetRequiredService<T>();
    private static void Authenticate(ServerCallContext context)
    {
        var token=context.GetHttpContext().Connection.LocalPort==5102
            ?Environment.GetEnvironmentVariable("WFC_HUB_WORKER_TOKEN"):Environment.GetEnvironmentVariable("WFC_HUB_AUTH_TOKEN");
        if(string.IsNullOrEmpty(token)||token.Length<24)throw new RpcException(new Status(StatusCode.Unauthenticated,"Worker token unavailable"));
        var expected=Encoding.UTF8.GetBytes("Bearer "+token);
        var actual=Encoding.UTF8.GetBytes(context.RequestHeaders.GetValue("authorization")??"");
        if(!CryptographicOperations.FixedTimeEquals(expected,actual))
            throw new RpcException(new Status(StatusCode.Unauthenticated,"Invalid Hub token"));
    }
    private static RpcException Reject(string reason)=>new(new Status(StatusCode.FailedPrecondition,reason));
    private static async Task<Frame> First(IAsyncStreamReader<Frame> input,string kind,CancellationToken ct)
    {
        if(!await input.MoveNext(ct)||input.Current.Kind!=kind)throw Reject("Invalid stream handshake");
        return input.Current;
    }
    private static async Task WriteWithDeadline(IServerStreamWriter<Frame> output,Frame frame,CancellationToken ct)
    {
        using var deadline=CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(TimeSpan.FromSeconds(5));
        await output.WriteAsync(frame,deadline.Token);
    }
    public override async Task Control(IAsyncStreamReader<Frame> input,IServerStreamWriter<Frame> output,ServerCallContext context)
    {
        Authenticate(context);
        if(!await input.MoveNext(context.CancellationToken))throw Reject("Missing registration");
        var first=input.Current;
        var distributed=first.Kind=="register-distributed";
        if(first.Kind!="register"&&!distributed || distributed!= (context.GetHttpContext().Connection.LocalPort==5102) ||
            distributed&&!HubConnectivityRouter.Enabled)throw Reject("Invalid connectivity mode");
        var registration=WorkerWire.Read<HubPushProcessorRegistration>(first);
        var session=Push.Enabled?Push.Register(registration):null;
        if(session is null)throw Reject("Cannot register matching session");
        var id=session.Identity.SessionId;
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken,session.Stop.Token,
            Get<IHostApplicationLifetime>().ApplicationStopping);
        try
        {
            session.Distributed=distributed;
            if(Push.Connect(id) is null)throw Reject("Cannot connect session");
            HubTelemetry.GrpcWorkerStreams.Add(1,new KeyValuePair<string,object?>("lane","control"));
            try
            {
                await WriteWithDeadline(output,WorkerWire.Pack("ready",session.Identity),stop.Token);
                if(distributed)
                {
                    await Router.RunControlAsync(session,input,output,stop.Token);
                    return;
                }
                var reader=ReadGrants();
                var writer=WriteAssignments();
                await Task.WhenAny(reader,writer);
                await stop.CancelAsync();
                await Task.WhenAll(reader,writer);
            }
            finally { HubTelemetry.GrpcWorkerStreams.Add(-1,new KeyValuePair<string,object?>("lane","control")); }
        }
        finally { Push.Close(id,streamEnded:true); }

        async Task ReadGrants()
        {
            while(await input.MoveNext(stop.Token))
            {
                var message=input.Current;
                if(message.Kind!="grants"||!Push.Offer(id,WorkerWire.Read<HubPushGrant[]>(message)))
                    throw Reject("Invalid or retired grant");
            }
        }
        async Task WriteAssignments()
        {
            while(!stop.IsCancellationRequested&&!Push.IsExpired(session))
            {
                using var pulse=CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
                pulse.CancelAfter(TimeSpan.FromSeconds(4));
                HubPushGrantResult frame;
                try {frame=await session.Results.Reader.ReadAsync(pulse.Token);}
                catch(OperationCanceledException) when(!stop.IsCancellationRequested)
                {await WriteWithDeadline(output,WorkerWire.Pack("pulse"),stop.Token);continue;}
                await Push.SendAsync(frame,(result,ct)=>WriteWithDeadline(output,WorkerWire.Pack("assignment",result),ct),stop.Token);
                HubTelemetry.GrpcWorkerAssignments.Add(frame.Tasks.Length);
            }
        }
    }
    public override async Task Execution(IAsyncStreamReader<Frame> input,IServerStreamWriter<Frame> output,ServerCallContext context)
    {
        Authenticate(context);
        var identity=WorkerWire.Read<HubPushOwnerSession>(await First(input,"attach",context.CancellationToken));
        var session=Push.AttachExecution(identity)??throw Reject("Execution stream must attach to live control session");
        if(session.Distributed!=(context.GetHttpContext().Connection.LocalPort==5102))
        {Push.Close(identity.SessionId);throw Reject("Session listener mismatch");}
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken,session.Stop.Token,
            Get<IHostApplicationLifetime>().ApplicationStopping);
        var queue=Channel.CreateBounded<Frame>(16);
        var results=Channel.CreateBounded<Frame>(16);
        HubTelemetry.GrpcWorkerStreams.Add(1,new KeyValuePair<string,object?>("lane","execution"));
        try
        {
            await WriteWithDeadline(output,WorkerWire.Pack("ready",identity),stop.Token);
            var reader=Read();
            var writer=Write();
            // A bounded pool per session permits independent durable operations;
            // the existing DB pool still owns global admission/backpressure.
            var workers=Enumerable.Range(0,Math.Clamp(session.Registration.WorkflowSlots+session.Registration.ActivitySlots,1,16))
                .Select(_=>Execute()).ToArray();
            var all=workers.Append(reader).Append(writer).ToArray();
            await Task.WhenAny(all);
            await stop.CancelAsync();
            await Task.WhenAll(all);
        }
        finally
        {
            HubTelemetry.GrpcWorkerStreams.Add(-1,new KeyValuePair<string,object?>("lane","execution"));
            Push.Close(identity.SessionId);
        }
        async Task Read()
        {
            while(await input.MoveNext(stop.Token))
            {
                var frame=input.Current;
                if(!Guid.TryParse(frame.Correlation,out _) || !Guid.TryParse(frame.ResourceId,out _))throw Reject("Invalid execution envelope");
                await queue.Writer.WriteAsync(frame,stop.Token);
            }
        }
        async Task Write()
        {
            await foreach(var frame in results.Reader.ReadAllAsync(stop.Token))
                await WriteWithDeadline(output,frame,stop.Token);
        }
        async Task Execute()
        {
            await foreach(var frame in queue.Reader.ReadAllAsync(stop.Token))
            {
                Frame answer;
                try {answer=await Dispatch(frame,session.Distributed,stop.Token);}
                catch(OperationCanceledException) when(stop.IsCancellationRequested){throw;}
                catch(Exception) {answer=WorkerWire.Pack("reply",null,frame.Correlation,status:503);}
                HubTelemetry.GrpcWorkerOperations.Add(1,
                    new KeyValuePair<string,object?>("operation",frame.Kind is "runtime" or "complete" or "commit" or
                        "heartbeat" or "fail" or "retired"?frame.Kind:"invalid"),
                    new KeyValuePair<string,object?>("outcome",answer.Status is >=200 and <300?"success":answer.Status>=500?"unavailable":"rejected"));
                await results.Writer.WriteAsync(answer,stop.Token);
            }
        }
    }

    private async Task<Frame> Dispatch(Frame frame,bool distributed,CancellationToken ct)
    {
        var id=Guid.Parse(frame.ResourceId);
        var native=Get<HubNativeWorkflowStore>();
        IResult result;
        switch(frame.Kind)
        {
            case "runtime":
                var runtime=await native.GetRuntimeAsync(id,ct);
                result=runtime is null?Results.NotFound():Results.Ok(runtime);
                break;
            case "complete":
                var request=WorkerWire.Read<HubTaskResultRequest>(frame);
                if(distributed)return await Router.CompleteAsync(frame,request,ct);
                if(request.DirectContinuation is not null &&
                    Environment.GetEnvironmentVariable("WFC_HUB_DIRECT_TEST_FAULT_WINDOW")=="hub-before-ack")
                    Console.WriteLine($"GRPC_FAULT_COMPLETION {id:D} {request.DirectContinuation.ReservationId:D}");
                result=await HubGatewayEndpoints.CompleteTaskAsync(id,request,
                    Get<HubTaskStore>(),Get<HubWorkflowStore>(),Get<HubRemoteWorkflowStore>(),native,
                    Get<HubReadinessBroadcaster>(),Get<HubCandidateAcquisition>(),Push,ct);
                break;
            case "commit":
                result=await HubGatewayEndpoints.CommitNativeAsync(id,WorkerWire.Read<HubNativeCommit>(frame),
                    native,Get<HubReadinessBroadcaster>(),Get<HubCandidateAcquisition>(),ct);
                break;
            case "heartbeat":
                result = await HubGatewayEndpoints.HeartbeatTaskAsync(id, WorkerWire.Read<HubTaskHeartbeatRequest>(frame),
                    Get<HubTaskStore>(), ct);
                break;
            case "fail":
                result = await HubGatewayEndpoints.FailTaskAsync(id, WorkerWire.Read<HubTaskFailureRequest>(frame),
                    Get<HubTaskStore>(), Get<HubWorkflowStore>(), Get<HubReadinessBroadcaster>(), Get<HubCandidateAcquisition>(), ct);
                break;
            case "retired" when distributed:
                result = Results.Ok(await Router.RetiredAsync(WorkerWire.Read<HubPushGrantRecovery>(frame), ct));
                break;
            default: result=Results.BadRequest();break;
        }
        return WorkerWire.Pack("reply",(result as IValueHttpResult)?.Value,frame.Correlation,
            status:(result as IStatusCodeHttpResult)?.StatusCode??200);
    }
}

using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Grpc;

namespace WorkflowCore.RemoteExecution;

// Two duplex RPCs, one channel and one session lifetime. All operations use
// bounded queues and correlated replies. No transparent retry of a mutation.
internal sealed class HubGrpcSession : IAsyncDisposable
{
    private readonly GrpcChannel _channel;
    private readonly AsyncDuplexStreamingCall<Frame,Frame> _control;
    private readonly AsyncDuplexStreamingCall<Frame,Frame> _execution;
    private readonly CancellationTokenSource _stop;
    private readonly SemaphoreSlim _controlWrite=new(1);
    private readonly Channel<Frame> _outgoing=Channel.CreateBounded<Frame>(32);
    private readonly SemaphoreSlim _inflight=new(32);
    private readonly ConcurrentDictionary<string,TaskCompletionSource<Frame>> _pending=new();
    private readonly Task _write;
    private readonly Task _read;
    public HubPushOwnerSession Identity {get;}
    public CancellationToken Stop => _stop.Token;
    private HubGrpcSession(GrpcChannel channel,AsyncDuplexStreamingCall<Frame,Frame> control,
        AsyncDuplexStreamingCall<Frame,Frame> execution,HubPushOwnerSession identity,CancellationTokenSource stop)
    {
        _channel=channel;_control=control;_execution=execution;Identity=identity;_stop=stop;
        _write=WriteAsync();_read=ReadAsync();
    }
    public static async Task<HubGrpcSession> ConnectAsync(Uri owner,string ownerId,HubPushProcessorRegistration registration,
        string bearer,CancellationToken ct,bool distributed=false,string? topologyCredential=null)
    {
        // The experiment uses port 5101 on the trusted owner host. HTTPS owners
        // retain TLS verification; the golden Compose lab deliberately uses h2c.
        var address=distributed?owner:new UriBuilder(owner){Port=5101}.Uri;
        var stop=CancellationTokenSource.CreateLinkedTokenSource(ct);
        var channel=GrpcChannel.ForAddress(address,new GrpcChannelOptions {
            MaxReceiveMessageSize=8*1024*1024,MaxSendMessageSize=8*1024*1024,
            HttpHandler=WorkflowCore.Hub.Client.HubWorkerTls.CreateGrpcHandler()});
        AsyncDuplexStreamingCall<Frame,Frame>? control=null,execution=null;
        try
        {
            var metadata=new Metadata{{"authorization",bearer}};
            if (!string.IsNullOrEmpty(topologyCredential))
                metadata.Add("x-wfc-processor-topology-key",topologyCredential);
            var stub=new WorkerTransport.WorkerTransportClient(channel);
            using var handshake=CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
            handshake.CancelAfter(TimeSpan.FromSeconds(5));
            using var registrationCancel=handshake.Token.Register(()=>stop.Cancel());
            control=stub.Control(metadata,cancellationToken:stop.Token);
            await control.RequestStream.WriteAsync(WorkerWire.Pack(distributed?"register-distributed":"register",registration),stop.Token);
            if(!await control.ResponseStream.MoveNext(stop.Token)||control.ResponseStream.Current.Kind!="ready")
                throw new IOException("gRPC control handshake failed");
            var identity=WorkerWire.Read<HubPushOwnerSession>(control.ResponseStream.Current);
            if((!distributed&&identity.OwnerId!=ownerId)||identity.SessionId==Guid.Empty||identity.InstanceId==Guid.Empty)throw new IOException("Wrong matching owner");
            execution=stub.Execution(metadata,cancellationToken:stop.Token);
            await execution.RequestStream.WriteAsync(WorkerWire.Pack("attach",identity),stop.Token);
            if(!await execution.ResponseStream.MoveNext(stop.Token)||execution.ResponseStream.Current.Kind!="ready"||
                WorkerWire.Read<HubPushOwnerSession>(execution.ResponseStream.Current)!=identity)
                throw new IOException("gRPC execution handshake failed");
            return new(channel,control,execution,identity,stop);
        }
        catch{stop.Cancel();control?.Dispose();execution?.Dispose();channel.Dispose();stop.Dispose();throw;}
    }
    public async Task RunControlAsync(Action<HubPushGrantResult> receive,Action<HubConnectivityRoute[]>? topology=null)
    {
        try
        {
            while(!_stop.IsCancellationRequested)
            {
                using var idle=CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                idle.CancelAfter(TimeSpan.FromSeconds(12));
                if(!await _control.ResponseStream.MoveNext(idle.Token))break;
                var frame=_control.ResponseStream.Current;
                if(frame.Kind=="assignment")receive(WorkerWire.Read<HubPushGrantResult>(frame));
                else if(frame.Kind=="topology"&&topology is not null)topology(WorkerWire.Read<HubConnectivityRoute[]>(frame));
                else if(frame.Kind!="pulse")throw new IOException("Invalid control response");
            }
        }
        finally{await _stop.CancelAsync();}
    }
    public async Task GrantsAsync(HubPushGrant[] grants,CancellationToken ct)
    {
        await _controlWrite.WaitAsync(ct);
        try {await _control.RequestStream.WriteAsync(WorkerWire.Pack("grants",grants),ct);}
        finally{_controlWrite.Release();}
    }
    public async Task DistributedGrantsAsync(HubPushGrantRecovery[] grants,CancellationToken ct)
    {
        await _controlWrite.WaitAsync(ct);
        try{await _control.RequestStream.WriteAsync(WorkerWire.Pack("distributed-grants",grants),ct);}
        finally{_controlWrite.Release();}
    }
    public async Task<HttpResponseMessage> CallAsync(string kind,Guid id,object? payload,CancellationToken ct)
    {
        using var timeout=CancellationTokenSource.CreateLinkedTokenSource(ct,_stop.Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        var token=timeout.Token;
        bool entered=false;
        var correlation=Guid.NewGuid().ToString("N");
        try
        {
            await _inflight.WaitAsync(token);entered=true;
            var promise=new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
            if(!_pending.TryAdd(correlation,promise))throw new InvalidOperationException("Duplicate correlation");
            await _outgoing.Writer.WriteAsync(WorkerWire.Pack(kind,payload,correlation,id.ToString("D")),token);
            var response=await promise.Task.WaitAsync(token);
            var http=new HttpResponseMessage((HttpStatusCode)response.Status);
            http.Content=new ByteArrayContent(response.Payload.ToByteArray());
            http.Content.Headers.ContentType=new MediaTypeHeaderValue("application/json");
            return http;
        }
        catch(Exception ex) when(!ct.IsCancellationRequested && ex is OperationCanceledException or RpcException or IOException or ChannelClosedException)
        {throw new HttpRequestException("Uncertain gRPC operation; use existing fenced retry",ex);}
        finally{_pending.TryRemove(correlation,out _);if(entered)_inflight.Release();}
    }
    private async Task WriteAsync()
    {
        try{await foreach(var frame in _outgoing.Reader.ReadAllAsync(_stop.Token))
            await _execution.RequestStream.WriteAsync(frame,_stop.Token);}
        catch(Exception) when(_stop.IsCancellationRequested){}
        catch{await _stop.CancelAsync();}
    }
    private async Task ReadAsync()
    {
        try{while(await _execution.ResponseStream.MoveNext(_stop.Token))
        {
            var reply=_execution.ResponseStream.Current;
            if(reply.Kind!="reply")throw new IOException("Invalid execution response");
            if(_pending.TryGetValue(reply.Correlation,out var promise))promise.TrySetResult(reply);
        }}
        catch(Exception) when(_stop.IsCancellationRequested){}
        catch{}
        finally{await _stop.CancelAsync();}
    }
    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _outgoing.Writer.TryComplete();
        await Task.WhenAll(_write,_read);
        _control.Dispose();_execution.Dispose();_channel.Dispose();
        // Outstanding executions may still observe cancellation and use the
        // existing REST fallback; do not dispose their synchronization objects.
    }
}

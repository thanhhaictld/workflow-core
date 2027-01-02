using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Grpc;

namespace WorkflowCore.Hub.Gateway;

// One router per Hub. Shared peer channels and a coalesced topology cache.
// The logical session on the actual matching owner is the admission authority.
internal sealed class HubConnectivityRouter(HubMatchingOwnership ownership,HubMultiplexedPush push,
    IServiceProvider services,ILogger<HubConnectivityRouter> log) : BackgroundService
{
    internal static bool Enabled=>Environment.GetEnvironmentVariable("WFC_HUB_CONNECTIVITY_MODE")=="distributed";
    private readonly string[] _peers=(Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_PEERS")??"")
        .Split(',',StringSplitOptions.TrimEntries|StringSplitOptions.RemoveEmptyEntries);
    private readonly ConcurrentDictionary<string,Lazy<GrpcChannel>> _channels=new(StringComparer.Ordinal);
    private int _faultWindowUsed;
    private readonly ConcurrentDictionary<string,string> _ownerUrls=new(StringComparer.Ordinal);
    private sealed class DirectoryEntry
    {
        public SemaphoreSlim Gate {get;}=new(1);
        public HubMatchingPartitionLease[] Owners=[];
        public DateTime RefreshAfter;
    }
    private readonly ConcurrentDictionary<string,DirectoryEntry> _directory=new(StringComparer.Ordinal);
    private T Get<T>() where T:notnull=>services.GetRequiredService<T>();
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer=new PeriodicTimer(TimeSpan.FromSeconds(2));
        while(await timer.WaitForNextTickAsync(ct))push.PruneLogical();
    }
    public override void Dispose()
    {
        foreach(var c in _channels.Values)if(c.IsValueCreated)c.Value.Dispose();
        base.Dispose();
    }
    private async Task<Frame> InvokeAsync(string url,Frame frame,CancellationToken ct)
    {
        if(url==ownership.AdvertiseUrl)return await LocalAsync(frame,ct);
        if(!_peers.Contains(url,StringComparer.Ordinal))throw new InvalidOperationException("Untrusted matching peer");
        var channel=PeerChannel(url);
        var token=PeerToken();
        using var call=new MatchingPeer.MatchingPeerClient(channel).InvokeAsync(frame,
            new Metadata{{"authorization","Bearer "+token}},
            deadline:DateTime.UtcNow.AddSeconds(frame.Kind=="complete"?35:3),cancellationToken:ct);
        return await call.ResponseAsync;
    }
    private GrpcChannel PeerChannel(string url)
    {
        if(!_peers.Contains(url,StringComparer.Ordinal))throw new InvalidOperationException("Untrusted matching peer");
        return _channels.GetOrAdd(url,u=>new Lazy<GrpcChannel>(()=>GrpcChannel.ForAddress(
            new UriBuilder(u){Scheme="https",Port=5103}.Uri,
            new GrpcChannelOptions{MaxReceiveMessageSize=8*1024*1024,MaxSendMessageSize=8*1024*1024,
                HttpHandler=HubPeerTls.CreateHandler()}))).Value;
    }
    private static string PeerToken()
    {
        var token=Environment.GetEnvironmentVariable("WFC_HUB_PEER_TOKEN");
        if(string.IsNullOrEmpty(token)||token.Length<24)throw new InvalidOperationException("Missing peer authentication");
        return token;
    }
    internal async Task<Frame> LocalAsync(Frame frame,CancellationToken ct)
    {
        switch(frame.Kind)
        {
            case "elect":
                var election=WorkerWire.Read<HubPeerElection>(frame);
                return WorkerWire.Pack("reply",await ownership.AcquirePartitionAsync(election.HubId,election.Partition,ct));
            case "open":
                return WorkerWire.Pack("reply",push.OpenLogical(WorkerWire.Read<HubPushProcessorRegistration>(frame)));
            case "touch":
                return WorkerWire.Pack("reply",push.TouchLogical(WorkerWire.Read<HubPushOwnerSession>(frame)));
            case "close":
                push.CloseLogical(WorkerWire.Read<HubPushOwnerSession>(frame));return WorkerWire.Pack("reply");
            case "admit":
                return WorkerWire.Pack("reply",await push.AdmitLogicalAsync(WorkerWire.Read<HubLogicalGrantBatch>(frame),ct));
            case "retired":
                var recovery=WorkerWire.Read<HubPushGrantRecovery>(frame);
                return WorkerWire.Pack("reply",recovery.Session.OwnerId==ownership.NodeId&&await push.IsRetiredAsync(recovery,ct));
            case "complete":
                var request=WorkerWire.Read<HubTaskResultRequest>(frame);
                if(request.DirectContinuation?.ActivityGrant.Session.OwnerId!=ownership.NodeId)
                    throw new InvalidOperationException("Wrong continuation owner");
                return await CompleteLocalAsync(frame,request,ct);
            default:throw new InvalidOperationException("Unknown peer operation");
        }
    }
    private async Task<HubMatchingPartitionLease[]> DirectoryAsync(string hub,CancellationToken ct)
    {
        var entry=_directory.GetOrAdd(hub,_=>new DirectoryEntry());
        await entry.Gate.WaitAsync(ct);
        try
        {
            if(entry.RefreshAfter>DateTime.UtcNow)return entry.Owners;
            var owners=(await ownership.ListPartitionsAsync(hub,ct,activeOnly:true)).ToDictionary(x=>x.Partition);
            foreach(var p in Enumerable.Range(0,ownership.PartitionCount).Where(p=>!owners.ContainsKey(p)))
            {
                try
                {
                    var preferred=ownership.PreferredUrl(p);
                    HubMatchingPartitionLease acquired;
                    try{acquired=WorkerWire.Read<HubMatchingPartitionLease>(await InvokeAsync(preferred,
                        WorkerWire.Pack("elect",new HubPeerElection(hub,p)),ct));}
                    catch(Exception)when(!ct.IsCancellationRequested)
                    {acquired=await ownership.AcquirePartitionAsync(hub,p,ct);}
                    owners[p]=acquired;
                }
                catch(Exception ex)when(!ct.IsCancellationRequested){log.LogDebug(ex,"Partition election unavailable");}
            }
            entry.Owners=owners.Values.Where(o=>_peers.Contains(o.OwnerUrl,StringComparer.Ordinal)).ToArray();
            foreach(var o in entry.Owners)_ownerUrls[o.OwnerId]=o.OwnerUrl;
            entry.RefreshAfter=DateTime.UtcNow.AddSeconds(2);
            return entry.Owners;
        }
        finally{entry.Gate.Release();}
    }
    internal async Task<bool> RetiredAsync(HubPushGrantRecovery recovery,CancellationToken ct)
    {
        // SQL proves retirement after owner change; only the exact current
        // owner incarnation may additionally prove admission has stopped.
        if(await push.IsRetiredAsync(recovery,ct))return true;
        var targets=_ownerUrls.TryGetValue(recovery.Session.OwnerId,out var url)?new[]{url}:_peers;
        foreach(var peer in targets.Where(p=>p!=ownership.AdvertiseUrl))
            try{if(WorkerWire.Read<bool>(await InvokeAsync(peer,WorkerWire.Pack("retired",recovery),ct)))return true;}
            catch(Exception)when(!ct.IsCancellationRequested){}
        return false;
    }
    internal async Task<Frame> CompleteAsync(Frame frame,HubTaskResultRequest request,CancellationToken ct)
    {
        if(request.DirectContinuation?.ActivityGrant is { } grant&&grant.Session.OwnerId!=ownership.NodeId&&
            _ownerUrls.TryGetValue(grant.Session.OwnerId,out var url))
        {
            HubTelemetry.ConnectivityDispatch.Add(1,new("path","remote"),new("operation","complete"));
            // Do not retry a mutation here. A lost reply is uncertain. The
            // processor retries the frozen result using fenced public REST.
            return await InvokeAsync(url,frame,ct);
        }
        HubTelemetry.ConnectivityDispatch.Add(1,new("path","local"),new("operation","complete"));
        return await CompleteLocalAsync(frame,request,ct);
    }
    private async Task<Frame> CompleteLocalAsync(Frame frame,HubTaskResultRequest request,CancellationToken ct)
    {
        var id=Guid.Parse(frame.ResourceId);
        if(request.DirectContinuation is not null&&Environment.GetEnvironmentVariable("WFC_HUB_DIRECT_TEST_FAULT_WINDOW")=="hub-before-ack")
            Console.WriteLine($"GRPC_FAULT_COMPLETION {id:D} {request.DirectContinuation.ReservationId:D}");
        var result=await HubTaskEndpoints.CompleteTaskAsync(id,request,Get<HubTaskStore>(),Get<HubWorkflowStore>(),
            Get<HubRemoteWorkflowStore>(),Get<HubNativeWorkflowStore>(),Get<HubReadinessBroadcaster>(),Get<HubCandidateAcquisition>(),push,ct);
        return WorkerWire.Pack("reply",(result as IValueHttpResult)?.Value,frame.Correlation,
            status:(result as IStatusCodeHttpResult)?.StatusCode??200);
    }
    internal sealed class LogicalPeer(string url,HubPushOwnerSession identity)
    {
        public string Url {get;}=url;
        public HubPushOwnerSession Identity {get;}=identity;
        public Channel<HubPushGrant[]> Batches {get;}=Channel.CreateBounded<HubPushGrant[]>(32);
        public Task Run {get;set;}=Task.CompletedTask;
        public volatile bool Failed;
        private readonly record struct Dispatch(HubPushGrant Grant,long Started,bool Held=false);
        private readonly ConcurrentDictionary<long,Dispatch> _outstanding=new();

        // Only the sender dequeues until it has stopped. Register before writing:
        // a failed write may already have reached the owner.
        public bool TryBeginDispatch(out HubPushGrant[] batch)
        {
            batch=[];
            if(Failed || !Batches.Reader.TryRead(out var next))return false;
            batch=next;
            var started=Stopwatch.GetTimestamp();
            foreach(var grant in batch)
                if(!_outstanding.TryAdd(grant.Sequence,new(grant,started)))
                    throw new InvalidOperationException("Duplicate grant");
            return true;
        }

        public void Validate(HubPushGrantResult result)
        {
            if(result.SessionId!=Identity.SessionId || !_outstanding.TryGetValue(result.Grant.Sequence,out var expected) ||
                result.Grant!=expected.Grant || expected.Held)
                throw new InvalidOperationException("Unexpected peer result");
        }

        public void HoldForFaultWindow(long sequence)=>
            _outstanding[sequence]=_outstanding[sequence] with { Held=true };

        public TimeSpan Complete(long sequence)
        {
            if(!_outstanding.TryRemove(sequence,out var entry))throw new InvalidOperationException("Duplicate peer result");
            return Stopwatch.GetElapsedTime(entry.Started);
        }

        public bool HasStalled(long now)
        {
            foreach(var entry in _outstanding.Values)
                if(!entry.Held && Stopwatch.GetElapsedTime(entry.Started,now)>TimeSpan.FromSeconds(3))return true;
            return false;
        }

        // After the sender and receiver stop, only attempted writes need reconciliation.
        public IEnumerable<HubPushGrantResult> DrainFailed()
        {
            Batches.Writer.TryComplete();
            foreach(var entry in _outstanding.Values)
                if(_outstanding.TryRemove(entry.Grant.Sequence,out _))
                    yield return new(Identity.SessionId,entry.Grant,[],true);
            while(Batches.Reader.TryRead(out var batch))
                foreach(var grant in batch)yield return new(Identity.SessionId,grant,[]);
        }
    }
    internal async Task RunControlAsync(HubMultiplexedPush.Session outer,IAsyncStreamReader<Frame> input,
        IServerStreamWriter<Frame> output,CancellationToken ct)
    {
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token=stop.Token;
        var peers=new ConcurrentDictionary<Guid,LogicalPeer>();
        var routes=new ConcurrentDictionary<(string Hub,int Partition),HubConnectivityRoute>();
        var outbox=Channel.CreateBounded<Frame>(Math.Max(8,outer.Registration.ActivitySlots+outer.Registration.WorkflowSlots+4));
        var pending=new Dictionary<long,HubPushGrant>();
        var gate=new object();
        long sequence=0;
        var refresh=Refresh();
        var reader=Read();
        var writer=Write();
        try{await Task.WhenAny(refresh,reader,writer);}
        finally
        {
            await stop.CancelAsync();
            try{await Task.WhenAll(refresh,reader,writer);}catch(OperationCanceledException)when(token.IsCancellationRequested){}
            finally
            {
                await Task.WhenAll(peers.Values.Select(p=>p.Run));
                await Task.WhenAll(peers.Values.Select(ClosePeer));
            }
        }
        async Task ClosePeer(LogicalPeer peer)
        {
            try{using var timeout=new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await InvokeAsync(peer.Url,WorkerWire.Pack("close",peer.Identity),timeout.Token);}
            catch(Exception){/* remote TTL closes orphaned logical sessions */}
        }
        async Task Refresh()
        {
            using var tick=new PeriodicTimer(TimeSpan.FromSeconds(2));
            do
            {
                if(push.IsExpired(outer))return;
                var owners=new List<HubMatchingPartitionLease>();
                foreach(var hub in outer.Registration.Capabilities.Select(c=>c.HubId).Distinct())
                    owners.AddRange(await DirectoryAsync(hub,token));
                foreach(var group in owners.GroupBy(o=>(o.OwnerId,o.OwnerUrl)))
                {
                    var peer=peers.Values.FirstOrDefault(p=>p.Identity.OwnerId==group.Key.OwnerId&&!p.Failed);
                    try
                    {
                        if(peer is not null&&!WorkerWire.Read<bool>(await InvokeAsync(peer.Url,WorkerWire.Pack("touch",peer.Identity),token)))
                        {peer.Failed=true;peer=null;}
                        if(peer is null)
                        {
                            var identity=WorkerWire.Read<HubPushOwnerSession>(await InvokeAsync(group.Key.OwnerUrl,
                                WorkerWire.Pack("open",outer.Registration with { Topology = outer.VerifiedTopology }),token));
                            if(identity.OwnerId!=group.Key.OwnerId)
                            {
                                await InvokeAsync(group.Key.OwnerUrl,WorkerWire.Pack("close",identity),token);
                                continue;
                            }
                            peer=new LogicalPeer(group.Key.OwnerUrl,identity);
                            peers.TryAdd(identity.SessionId,peer);
                            peer.Run=Pump(peer);
                        }
                        foreach(var owner in group)
                            routes[(owner.HubId,owner.Partition)]=new(owner.HubId,owner.Partition,owner.Epoch,owner.LeaseUntil,peer.Identity);
                    }
                    catch(Exception ex)when(!token.IsCancellationRequested)
                    {if(peer is not null)peer.Failed=true;log.LogDebug(ex,"Logical owner unavailable");}
                }
                var active=owners.Select(o=>(o.HubId,o.Partition,o.OwnerId,o.Epoch)).ToHashSet();
                foreach(var (key,route) in routes.ToArray())
                    if(!active.Contains((route.HubId,route.Partition,route.Session.OwnerId,route.OwnerEpoch))||
                        !peers.TryGetValue(route.Session.SessionId,out var p)||p.Failed||route.LeaseUntil<=DateTime.UtcNow)
                        routes.TryRemove(key,out _);
                foreach(var peer in peers.Values.Where(p=>p.Failed||!owners.Any(o=>o.OwnerId==p.Identity.OwnerId)).ToArray())
                {
                    peer.Failed=true;
                    peer.Batches.Writer.TryComplete();
                    // Stop admitting old identities, even if an RPC was lost.
                    await ClosePeer(peer);
                    if(peer.Run.IsCompleted)peers.TryRemove(peer.Identity.SessionId,out _);
                }
                await outbox.Writer.WriteAsync(WorkerWire.Pack("topology",routes.Values.ToArray()),token);
            }while(await tick.WaitForNextTickAsync(token));
        }
        async Task Read()
        {
            while(await input.MoveNext(token))
            {
                var f=input.Current;
                if(f.Kind!="distributed-grants"||!push.Offer(outer.Identity.SessionId,[]))
                    throw new RpcException(new Status(StatusCode.FailedPrecondition,"Invalid gateway grant"));
                var grants=WorkerWire.Read<HubPushGrantRecovery[]>(f);
                lock(gate)
                {
                    var a=pending.Values.Where(g=>g.Kind==HubPushTaskKind.Activity).Sum(g=>g.Credits);
                    var w=pending.Values.Where(g=>g.Kind==HubPushTaskKind.Workflow).Sum(g=>g.Credits);
                    foreach(var recovery in grants)
                    {
                        var g=recovery.Grant;
                        if(g.Sequence<=sequence||g.Credits is <1 or >4||g.Partition<0||g.Partition>=ownership.PartitionCount||
                            !outer.Capabilities.ContainsKey((g.HubId,g.Kind)))
                            throw new InvalidOperationException("Invalid distributed grant sequence or scope");
                        sequence=g.Sequence;
                        if(g.Kind==HubPushTaskKind.Activity)a+=g.Credits;else w+=g.Credits;
                        if(a>outer.Registration.ActivitySlots||w>outer.Registration.WorkflowSlots)
                            throw new InvalidOperationException("Distributed pending credits exceed capacity");
                        pending.Add(g.Sequence,g);
                    }
                }
                foreach(var group in grants.GroupBy(g=>g.Session))
                {
                    var accepted=new List<HubPushGrant>();
                    foreach(var recovery in group)
                    {
                        var g=recovery.Grant;
                        if(routes.TryGetValue((g.HubId,g.Partition),out var route)&&route.Session==recovery.Session&&
                            route.OwnerEpoch==g.OwnerEpoch&&peers.TryGetValue(group.Key.SessionId,out var peer)&&!peer.Failed)
                            accepted.Add(g);
                        else await Deliver(new(recovery.Session.SessionId,g,[]));
                    }
                    if(accepted.Count==0)continue;
                    if(!peers.TryGetValue(group.Key.SessionId,out var target)||!target.Batches.Writer.TryWrite(accepted.ToArray()))
                        foreach(var g in accepted)await Deliver(new(group.Key.SessionId,g,[]));
                }
            }
        }
        async Task Deliver(HubPushGrantResult result)
        {
            await outbox.Writer.WriteAsync(WorkerWire.Pack("assignment",result),token);
        }
        async Task Pump(LogicalPeer peer)
        {
            using var streamStop=CancellationTokenSource.CreateLinkedTokenSource(token);
            var streamToken=streamStop.Token;
            AsyncDuplexStreamingCall<Frame,Frame>? call=null;
            Task? local=null;
            var handshakeCompleted=false;
            var requests=Channel.CreateBounded<HubPushGrant[]>(32);
            var replies=Channel.CreateBounded<Frame>(Math.Max(8,outer.Registration.ActivitySlots+outer.Registration.WorkflowSlots));
            try
            {
                Func<HubPushGrant[],Task> send;
                Func<Task<Frame>> receive;
                if(peer.Url==ownership.AdvertiseUrl)
                {
                    local=push.StreamLogicalAsync(peer.Identity,
                        async c=>await requests.Reader.WaitToReadAsync(c)?await requests.Reader.ReadAsync(c):null,
                        async (result,c)=>await replies.Writer.WriteAsync(WorkerWire.Pack("assignment",result),c),
                        async c=>await replies.Writer.WriteAsync(WorkerWire.Pack("ready"),c),streamToken);
                    _=local.ContinueWith(t=>replies.Writer.TryComplete(t.Exception?.GetBaseException()),
                        CancellationToken.None,TaskContinuationOptions.ExecuteSynchronously,TaskScheduler.Default);
                    send=async batch=>await requests.Writer.WriteAsync(batch,streamToken);
                    receive=async ()=>await replies.Reader.ReadAsync(streamToken);
                }
                else
                {
                    call=new MatchingPeer.MatchingPeerClient(PeerChannel(peer.Url)).Admit(
                        new Metadata{{"authorization","Bearer "+PeerToken()}},cancellationToken:streamToken);
                    await call.RequestStream.WriteAsync(WorkerWire.Pack("open",peer.Identity),streamToken)
                        .WaitAsync(TimeSpan.FromSeconds(3),token);
                    send=async batch=>await call.RequestStream.WriteAsync(WorkerWire.Pack("admit",batch),streamToken);
                    receive=async ()=>await call.ResponseStream.MoveNext(streamToken)?call.ResponseStream.Current:
                        throw new IOException("Peer admission stream ended");
                }
                try
                {
                    var ready=await receive().WaitAsync(TimeSpan.FromSeconds(3),token);
                    if(ready.Kind!="ready")throw new InvalidOperationException("Invalid peer admission handshake");
                }
                catch(RpcException e) when(e.StatusCode==StatusCode.Unimplemented)
                {
                    // No grant has been submitted, so unary fallback cannot replay admission.
                    await PumpLegacy(peer);
                    return;
                }
                handshakeCompleted=true;
                async Task Send()
                {
                    while(await peer.Batches.Reader.WaitToReadAsync(streamToken))
                    {
                        streamToken.ThrowIfCancellationRequested();
                        if(!peer.TryBeginDispatch(out var batch))return;
                        HubTelemetry.ConnectivityDispatch.Add(batch.Length,new("path",peer.Url==ownership.AdvertiseUrl?"local":"remote"),new("operation","admit"));
                        await send(batch);
                    }
                }
                Task? heldDelivery=null;
                async Task DeliverResult(HubPushGrantResult result)
                {
                    await Deliver(result);
                    var elapsed=peer.Complete(result.Grant.Sequence);
                    HubTelemetry.ConnectivityGrantDuration.Record(elapsed.TotalSeconds,
                        new("path",peer.Url==ownership.AdvertiseUrl?"local":"remote"),
                        new("outcome",result.Uncertain?"uncertain":result.Tasks.Length==0?"empty":"assigned"));
                }
                async Task DeliverAfterFaultWindow(HubPushGrantResult result)
                {
                    await Task.Delay(TimeSpan.FromSeconds(30),streamToken);
                    await DeliverResult(result);
                }
                async Task Receive()
                {
                    while(true)
                    {
                        var frame=await receive();
                        if(frame.Kind!="assignment")throw new InvalidOperationException("Invalid peer result");
                        var result=WorkerWire.Read<HubPushGrantResult>(frame);
                        peer.Validate(result);
                        // Keep the deterministic remote post-commit/pre-delivery crash window.
                        if(peer.Url!=ownership.AdvertiseUrl &&
                            Environment.GetEnvironmentVariable("WFC_HUB_CONNECTIVITY_TEST_FAULT_WINDOW")=="remote-after-admit" &&
                            result.Tasks.Length>0 && Interlocked.Exchange(ref _faultWindowUsed,1)==0)
                        {
                            // Keep reading siblings while only this committed grant is held.
                            peer.HoldForFaultWindow(result.Grant.Sequence);
                            var task=result.Tasks[0];
                            Console.WriteLine($"CONNECTIVITY_FAULT_AFTER_ADMIT {task.Id:D} {task.Epoch} {peer.Identity.OwnerId}");
                            heldDelivery=DeliverAfterFaultWindow(result);
                            continue;
                        }
                        await DeliverResult(result);
                    }
                }
                async Task Watch()
                {
                    using var tick=new PeriodicTimer(TimeSpan.FromMilliseconds(250));
                    while(await tick.WaitForNextTickAsync(streamToken))
                    {
                        if(peer.HasStalled(Stopwatch.GetTimestamp()))
                            throw new TimeoutException("Logical admission stream stalled");
                    }
                }
                var sender=Send(); var receiver=Receive(); var watchdog=Watch();
                try { await await Task.WhenAny(sender,receiver,watchdog); }
                finally
                {
                    await streamStop.CancelAsync();
                    try { await Task.WhenAll(sender,receiver,watchdog); } catch when(streamToken.IsCancellationRequested) { }
                    if(heldDelivery is not null)
                        try { await heldDelivery; } catch(OperationCanceledException) when(streamToken.IsCancellationRequested) { }
                }
                throw new IOException("Peer admission stream ended");
            }
            catch(RpcException e) when(e.StatusCode==StatusCode.Unimplemented && !handshakeCompleted && !token.IsCancellationRequested)
            {
                await PumpLegacy(peer);
            }
            catch(Exception) when(!token.IsCancellationRequested)
            {
                peer.Failed=true;
                peer.Batches.Writer.TryComplete();
                await streamStop.CancelAsync();
                await ClosePeer(peer);
                foreach(var result in peer.DrainFailed())await Deliver(result);
            }
            catch(OperationCanceledException) when(token.IsCancellationRequested) { }
            finally
            {
                await streamStop.CancelAsync();
                call?.Dispose();
                if(local is not null)try { await local; } catch when(streamToken.IsCancellationRequested) { }
            }
        }
        async Task PumpLegacy(LogicalPeer peer)
        {
            try
            {
                while(await peer.Batches.Reader.WaitToReadAsync(token))
                {
                    token.ThrowIfCancellationRequested();
                    if(!peer.TryBeginDispatch(out var batch))break;
                    HubPushGrantResult[] results;
                    try
                    {
                        HubTelemetry.ConnectivityDispatch.Add(batch.Length,new("path",peer.Url==ownership.AdvertiseUrl?"local":"remote"),new("operation","admit"));
                        results=WorkerWire.Read<HubPushGrantResult[]>(await InvokeAsync(peer.Url,
                            WorkerWire.Pack("admit",new HubLogicalGrantBatch(peer.Identity,batch)),token));
                        if(results.Length!=batch.Length||results.Any(x=>x.SessionId!=peer.Identity.SessionId)||
                            !results.Select(x=>x.Grant.Sequence).Order().SequenceEqual(batch.Select(x=>x.Sequence).Order()))
                            throw new InvalidOperationException("Incomplete owner response");
                        // CI-only deterministic post-commit / pre-delivery crash window.
                        // No database lock or owner RPC remains outstanding here.
                        if(peer.Url!=ownership.AdvertiseUrl &&
                            Environment.GetEnvironmentVariable("WFC_HUB_CONNECTIVITY_TEST_FAULT_WINDOW")=="remote-after-admit" &&
                            results.FirstOrDefault(x=>x.Tasks.Length>0) is { } leased &&
                            Interlocked.Exchange(ref _faultWindowUsed,1)==0)
                        {
                            var task=leased.Tasks[0];
                            Console.WriteLine($"CONNECTIVITY_FAULT_AFTER_ADMIT {task.Id:D} {task.Epoch} {peer.Identity.OwnerId}");
                            await Task.Delay(TimeSpan.FromSeconds(30),token);
                        }
                    }
                    catch(Exception)when(!token.IsCancellationRequested)
                    {
                        peer.Failed=true;
                        peer.Batches.Writer.TryComplete();
                        await ClosePeer(peer);
                        break;
                    }
                    foreach(var result in results)
                    {
                        await Deliver(result);
                        peer.Complete(result.Grant.Sequence);
                    }
                }
                foreach(var result in peer.DrainFailed())await Deliver(result);
            }
            catch(OperationCanceledException)when(token.IsCancellationRequested){}
            catch{await stop.CancelAsync();}
        }
        async Task Write()
        {
            await foreach(var frame in outbox.Reader.ReadAllAsync(token))
            {
                // Retire pending budget before delivery; the processor's ledger
                // still reserves all returned leases until completion/recovery.
                if(frame.Kind=="assignment")
                {
                    var result=WorkerWire.Read<HubPushGrantResult>(frame);
                    lock(gate)pending.Remove(result.Grant.Sequence);
                    HubTelemetry.GrpcWorkerAssignments.Add(result.Tasks.Length);
                }
                using var timeout=CancellationTokenSource.CreateLinkedTokenSource(token);
                timeout.CancelAfter(TimeSpan.FromSeconds(5));
                await output.WriteAsync(frame,timeout.Token);
            }
        }
    }
}

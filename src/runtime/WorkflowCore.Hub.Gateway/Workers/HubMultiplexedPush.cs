using System.Threading.Channels;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

/// <summary>One SSE stream per processor on this Gateway, with one-shot shard grants.</summary>
internal sealed class HubMultiplexedPush(
    HubPushSessions legacy, HubMatchingOwnership ownership, HubMatchingPartitionLeaseStore partitions,
    HubTaskStore tasks, HubCandidateAcquisition candidate, ILogger<HubMultiplexedPush> logger)
{
    internal sealed class Session(HubPushProcessorRegistration registration, HubPushOwnerSession identity, HubProcessorTopology? verifiedTopology = null)
    {
        public HubPushProcessorRegistration Registration { get; } = registration;
        public HubProcessorTopology? VerifiedTopology { get; } = verifiedTopology;
        public HubPushOwnerSession Identity { get; } = identity;
        public Dictionary<(string, HubPushTaskKind), HubPushCapabilities> Capabilities { get; } =
            registration.Capabilities.ToDictionary(c => (c.HubId, c.Kind));
        public Dictionary<long, HubPushGrant> Pending { get; } = new();
        public Channel<HubPushGrantResult> Results { get; } = Channel.CreateBounded<HubPushGrantResult>(
            registration.ActivitySlots + registration.WorkflowSlots);
        public CancellationTokenSource Stop { get; } = new();
        public DateTime Expires { get; set; } = DateTime.UtcNow.AddSeconds(HubPushSessions.TtlSeconds);
        public long Sequence { get; set; }
        public bool Connected { get; set; }
        public bool ExecutionAttached { get; set; }
        public bool Distributed { get; set; }
        public bool Logical { get; set; }
        public bool LogicalBusy { get; set; }
        public bool Closing { get; set; }
    }

    private readonly object _gate = new();
    private readonly Dictionary<Guid, Session> _sessions = new();
    private readonly HashSet<Guid> _processors = new();
    private readonly Guid _instance = Guid.NewGuid();
    private DateTime _lastPrune;
    private long _claims, _emptyClaims, _deliveries, _ended;
    private readonly int _beforeSendMs = int.TryParse(
        Environment.GetEnvironmentVariable("WFC_HUB_PUSH_TEST_BEFORE_SEND_MS"), out var delay)
        ? Math.Clamp(delay, 0, 60000) : 0;

    public bool Enabled => legacy.Enabled && ownership.Enabled;
    public long Claims => Interlocked.Read(ref _claims);
    public long EmptyClaims => Interlocked.Read(ref _emptyClaims);
    public long Deliveries => Interlocked.Read(ref _deliveries);
    public long EndedSessions => Interlocked.Read(ref _ended);
    public int ConnectedCount
    {
        get { lock (_gate) return _sessions.Values.Count(s => s.Connected); }
    }

    public object AffinitySessions()
    {
        lock (_gate)
        {
            var verified = 0; var unverified = 0;
            foreach (var session in _sessions.Values)
            {
                if (!session.Connected || session.Closing) continue;
                if (session.VerifiedTopology is null) unverified++;
                else verified++;
            }
            return new { verified, unverified };
        }
    }

    public Session? Register(HubPushProcessorRegistration registration, string? credential = null)
    {
        registration.Topology?.Validate();
        var verifiedTopology = HubTopologyAuthorization.Verify(registration.Topology, credential,
            Environment.GetEnvironmentVariable("WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS"));
        return RegisterVerified(registration, verifiedTopology);
    }

    private Session? RegisterVerified(HubPushProcessorRegistration registration, HubProcessorTopology? verifiedTopology)
    {
        if (registration.ProcessorId == Guid.Empty || registration.PartitionCount != ownership.PartitionCount ||
            registration.ActivitySlots is < 0 or > 256 || registration.WorkflowSlots is < 0 or > 256 ||
            registration.ActivitySlots + registration.WorkflowSlots == 0 ||
            registration.Capabilities is not { Length: > 0 and <= 256 } ||
            registration.Capabilities.Any(c => c is null || !ValidCapabilities(c)) ||
            registration.Capabilities.Select(c => (c.HubId, c.Kind)).Distinct().Count() !=
                registration.Capabilities.Length)
            throw new ArgumentException("Invalid processor push registration");
        lock (_gate)
        {
            var now = DateTime.UtcNow;
            if (now - _lastPrune > TimeSpan.FromSeconds(5))
            {
                _lastPrune = now;
                foreach (var session in _sessions.Values.Where(s => !s.Connected && s.Expires <= now).ToArray())
                {
                    session.Closing = true;
                    RemoveIfDrained(session);
                }
            }
            if (_sessions.Count >= 8192 || !_processors.Add(registration.ProcessorId)) return null;
            var identity = new HubPushOwnerSession(Guid.NewGuid(), _instance, ownership.NodeId);
            var result = new Session(registration, identity, verifiedTopology);
            _sessions.Add(identity.SessionId, result);
            HubTelemetry.RecordTopologyRegistration(verifiedTopology is not null);
            return result;
        }
    }

    private static bool ValidCapabilities(HubPushCapabilities c) =>
        !string.IsNullOrWhiteSpace(c.HubId) && c.HubId.Length <= 80 &&
        c.Kind is HubPushTaskKind.Activity or HubPushTaskKind.Workflow &&
        c.Tasks is { Length: > 0 and <= 128 } &&
        c.Tasks.All(t => t is not null && t.HubId == c.HubId && t.Version > 0 &&
            !string.IsNullOrWhiteSpace(t.TaskType) && t.TaskType.Length <= 80 &&
            IsWorkflow(t.TaskType) == (c.Kind == HubPushTaskKind.Workflow)) &&
        (c.Kind == HubPushTaskKind.Activity ? c.Workflows is null or { Length: 0 } :
            c.Workflows is { Length: > 0 and <= 128 } && c.Workflows.All(w =>
                w is not null && w.HubId == c.HubId && w.Version > 0 &&
                !string.IsNullOrWhiteSpace(w.DefinitionId) && w.DefinitionId.Length <= 128));

    private static bool IsWorkflow(string taskType) => taskType is "__workflow__" or "__native_workflow__";

    public Session? Connect(Guid id)
    {
        lock (_gate)
        {
            if (!_sessions.TryGetValue(id, out var s) || s.Closing || s.Connected || s.Expires <= DateTime.UtcNow)
                return null;
            s.Connected = true;
            return s;
        }
    }

    // An internal logical owner session uses the exact same sequence, candidate
    // demand and lease identity as the direct transport. No physical worker
    // connection or new DB transaction is needed.
    internal HubPushOwnerSession OpenLogical(HubPushProcessorRegistration registration)
    {
        var s=RegisterVerified(registration with {ProcessorId=Guid.NewGuid()}, registration.Topology)??throw new InvalidOperationException("Logical owner session capacity exhausted");
        lock(_gate)s.Logical=true;
        if(Connect(s.Identity.SessionId) is null)throw new InvalidOperationException("Logical owner session expired");
        return s.Identity;
    }

    internal bool TouchLogical(HubPushOwnerSession identity)
    {
        lock(_gate)
            if(!_sessions.TryGetValue(identity.SessionId,out var s)||s.Identity!=identity||!s.Logical)return false;
        return Offer(identity.SessionId,[]);
    }

    internal void CloseLogical(HubPushOwnerSession identity)
    {
        lock(_gate)
            if(!_sessions.TryGetValue(identity.SessionId,out var s)||s.Identity!=identity||!s.Logical)return;
        Close(identity.SessionId,streamEnded:true);
    }

    internal void PruneLogical()
    {
        HubPushOwnerSession[] expired;
        lock(_gate)expired=_sessions.Values.Where(s=>s.Logical&&s.Expires<=DateTime.UtcNow&&!s.Closing)
            .Select(s=>s.Identity).ToArray();
        foreach(var identity in expired)CloseLogical(identity);
    }

    internal async Task<HubPushGrantResult[]> AdmitLogicalAsync(HubLogicalGrantBatch batch,CancellationToken ct)
    {
        Session s;
        lock(_gate)
        {
            if(!_sessions.TryGetValue(batch.Session.SessionId,out s!)||s.Identity!=batch.Session||!s.Logical||s.LogicalBusy||
                s.Closing||batch.Grants.Length==0)throw new InvalidOperationException("Logical owner session unavailable");
            s.LogicalBusy=true;
        }
        try
        {
            if(!Offer(s.Identity.SessionId,batch.Grants))throw new InvalidOperationException("Invalid logical grant batch");
            using var stop=CancellationTokenSource.CreateLinkedTokenSource(ct,s.Stop.Token);
            var results=new HubPushGrantResult[batch.Grants.Length];
            for(var i=0;i<results.Length;i++)results[i]=await s.Results.Reader.ReadAsync(stop.Token);
            // One batch at a time, exact sequence coverage. On ambiguous outcomes
            // close the session; never re-admit the same grant.
            if(!results.Select(f=>f.Grant.Sequence).Order().SequenceEqual(batch.Grants.Select(g=>g.Sequence).Order()))
                throw new InvalidOperationException("Logical grant result mismatch");
            return results;
        }
        catch{CloseLogical(s.Identity);throw;}
        finally{lock(_gate)s.LogicalBusy=false;}
    }

    // A single ordered input owns the session; results are drained independently.
    // Closing the stream cancels uncommitted demand but never releases leases.
    internal async Task StreamLogicalAsync(HubPushOwnerSession identity,
        Func<CancellationToken,Task<HubPushGrant[]?>> receive,
        Func<HubPushGrantResult,CancellationToken,Task> send,
        Func<CancellationToken,Task> ready,CancellationToken ct)
    {
        Session s;
        lock(_gate)
        {
            if(!_sessions.TryGetValue(identity.SessionId,out s!)||s.Identity!=identity||!s.Logical||
                s.LogicalBusy||s.Closing)throw new InvalidOperationException("Logical owner session unavailable");
            s.LogicalBusy=true;
        }
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(ct,s.Stop.Token);
        try
        {
            await ready(stop.Token);
            async Task Read()
            {
                while(await receive(stop.Token) is { } grants)
                    if(grants.Length==0||!Offer(identity.SessionId,grants))
                        throw new InvalidOperationException("Invalid logical grant batch");
            }
            async Task Write()
            {
                while(true)await send(await s.Results.Reader.ReadAsync(stop.Token),stop.Token);
            }
            var reader=Read(); var writer=Write();
            try { await await Task.WhenAny(reader,writer); }
            finally
            {
                await stop.CancelAsync();
                try { await Task.WhenAll(reader,writer); } catch when(stop.IsCancellationRequested) { }
            }
        }
        finally
        {
            CloseLogical(identity);
            lock(_gate)s.LogicalBusy=false;
        }
    }

    internal Session? AttachExecution(HubPushOwnerSession identity)
    {
        lock (_gate)
        {
            if (!_sessions.TryGetValue(identity.SessionId,out var session) ||
                session.Identity!=identity || !session.Connected || session.Closing ||
                session.ExecutionAttached || session.Logical || session.Expires<=DateTime.UtcNow) return null;
            session.ExecutionAttached=true;
            return session;
        }
    }

    public bool Offer(Guid id, HubPushGrant[] grants)
    {
        Session session;
        lock (_gate)
        {
            if (!_sessions.TryGetValue(id, out session!) || session.Closing || !session.Connected ||
                session.Expires <= DateTime.UtcNow || grants.Length > 512) return false;
            var sequence = session.Sequence;
            var activity = 0;
            var workflow = 0;
            foreach (var grant in grants)
            {
                if (grant is null || !ValidGrant(grant) || grant.Sequence <= sequence ||
                    !session.Capabilities.ContainsKey((grant.HubId, grant.Kind))) return false;
                sequence = grant.Sequence;
                if (grant.Kind == HubPushTaskKind.Activity) activity += grant.Credits;
                else workflow += grant.Credits;
            }
            foreach (var grant in session.Pending.Values)
                if (grant.Kind == HubPushTaskKind.Activity) activity += grant.Credits;
                else workflow += grant.Credits;
            if (activity > session.Registration.ActivitySlots || workflow > session.Registration.WorkflowSlots)
                return false;
            foreach (var grant in grants) session.Pending.Add(grant.Sequence, grant);
            session.Sequence = sequence;
            session.Expires = DateTime.UtcNow.AddSeconds(HubPushSessions.TtlSeconds);
        }
        foreach (var grant in grants) _ = AdmitAsync(session, grant);
        return true;
    }

    internal HubDirectContinuationAuthorization? AuthorizeDirect(HubTaskResultRequest request,string hub)
    {
        if(!Enabled || request.DirectContinuation is not { } offer || offer.ReservationId==Guid.Empty ||
            offer.ActivityGrant is not { Session: not null, Grant: not null } recovery ||
            !ValidGrant(recovery.Grant) || recovery.Grant.Kind!=HubPushTaskKind.Activity ||
            recovery.Grant.HubId!=hub || recovery.LeaseOwner!=request.WorkerId)return null;
        lock(_gate)
        {
            if(!_sessions.TryGetValue(recovery.Session.SessionId,out var session) || session.Identity!=recovery.Session ||
                !session.Connected || session.Closing || session.Expires<=DateTime.UtcNow ||
                session.Registration.WorkflowSlots<2 || recovery.Grant.Sequence>session.Sequence ||
                !session.Capabilities.TryGetValue((hub,HubPushTaskKind.Workflow),out var capability) ||
                !capability.Tasks.Any(t=>t.TaskType=="__native_workflow__" && t.Version==1) || capability.Workflows is not {Length:>0} pins)return null;
            var owner=ownership.LocalPartition(hub,recovery.Grant.Partition,recovery.Grant.OwnerEpoch);
            return owner is null?null:new(offer,owner,ownership.PartitionCount,pins);
        }
    }

    private bool ValidGrant(HubPushGrant grant) => grant.Partition >= 0 &&
        grant.Partition < ownership.PartitionCount && grant.Sequence > 0 && grant.OwnerEpoch > 0 &&
        !string.IsNullOrWhiteSpace(grant.HubId) && grant.HubId.Length <= 80 &&
        grant.Credits is >= 1 and <= 4 && grant.Kind is HubPushTaskKind.Activity or HubPushTaskKind.Workflow;

    private async Task AdmitAsync(Session session, HubPushGrant grant)
    {
        IReadOnlyList<HubLeasedTask> leases = [];
        var uncertain = false;
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(session.Stop.Token);
        deadline.CancelAfter(TimeSpan.FromMilliseconds(850));
        try
        {
            var owner = ownership.LocalPartition(grant.HubId, grant.Partition, grant.OwnerEpoch);
            if (owner is not null && !deadline.IsCancellationRequested)
            {
                var capabilities = session.Capabilities[(grant.HubId, grant.Kind)];
                var worker = new HubPushGrantRecovery(session.Identity, grant).LeaseOwner;
                var request = new HubClaimRequest(worker, [grant.HubId], capabilities.Tasks, grant.Credits,
                    capabilities.Workflows, grant.Partition, ownership.PartitionCount)
                 { ProcessorTopology = session.VerifiedTopology };
                Interlocked.Increment(ref _claims);
                if (candidate.Enabled)
                {
                    try { leases = await candidate.AcquireAsync(request, deadline.Token, owner); }
                    catch (HubCandidateCapacityException) when (!deadline.IsCancellationRequested)
                    { leases = await ClaimSingleAsync(request, owner); }
                }
                else leases = await ClaimSingleAsync(request, owner);
            }
        }
        // Candidate cancellation waits for any active admission. Only its
        // demand token can prove that a timeout returned no committed leases.
        catch (OperationCanceledException e) when (e.CancellationToken == deadline.Token) { }
        catch (Exception e)
        {
            uncertain = true;
            logger.LogDebug(e, "Push grant {Grant} admission requires reconciliation", grant.Sequence);
        }
        if (leases.Count == 0 && !uncertain) Interlocked.Increment(ref _emptyClaims);
        bool overflow;
        lock (_gate)
        {
            session.Pending.Remove(grant.Sequence);
            overflow = !session.Closing && !session.Results.Writer.TryWrite(
                new HubPushGrantResult(session.Identity.SessionId, grant, leases.ToArray(), uncertain));
            RemoveIfDrained(session);
        }
        if (overflow) Close(session.Identity.SessionId);
    }

    // The compatibility claim always takes the same durable owner fence.
    // Keep its DB transaction independent of the transient SSE request.
    private Task<IReadOnlyList<HubLeasedTask>> ClaimSingleAsync(
        HubClaimRequest request, HubMatchingPartitionLease owner) =>
        tasks.ClaimAsync(request.WorkerId, request.Hubs, request.Capabilities, 1, TimeSpan.FromSeconds(45),
            CancellationToken.None, request.Workflows, request.MatchingPartition,
            request.MatchingPartitionCount, deferWhenBusy: true,
            ownerFence: new HubClaimOwnerFence(owner.OwnerId, owner.Epoch), topology: request.ProcessorTopology);

    public bool IsExpired(Session session)
    {
        lock (_gate) return session.Expires <= DateTime.UtcNow;
    }

    public async Task SendAsync(HubPushGrantResult frame,
        Func<HubPushGrantResult, CancellationToken, Task> send, CancellationToken ct)
    {
        if (_beforeSendMs > 0 && frame.Tasks.Length > 0) await Task.Delay(_beforeSendMs, ct);
        await send(frame, ct);
        Interlocked.Add(ref _deliveries, frame.Tasks.Length);
    }

    public void Close(Guid id, bool streamEnded = false)
    {
        Session session;
        lock (_gate)
        {
            if (!_sessions.TryGetValue(id, out session!)) return;
            session.Closing = true;
            if (streamEnded) session.Connected = false;
            RemoveIfDrained(session);
        }
        session.Stop.Cancel();
        // A dead SSE stream cannot consume uncommitted matcher credits.
        // Do not release committed or ambiguous leases: they remain fenced.
        if (candidate.Enabled) candidate.CancelUncommittedSessionCredits(session.Identity.SessionId);
    }

    private void RemoveIfDrained(Session session)
    {
        if (!session.Closing || session.Connected || session.Pending.Count != 0 ||
            !_sessions.Remove(session.Identity.SessionId)) return;
        _processors.Remove(session.Registration.ProcessorId);
        Interlocked.Increment(ref _ended);
    }

    public async Task<bool> IsRetiredAsync(HubPushGrantRecovery recovery, CancellationToken ct)
    {
        if (recovery.Session is null || recovery.Grant is null || !ValidGrant(recovery.Grant) ||
            recovery.Session.SessionId == Guid.Empty || recovery.Session.InstanceId == Guid.Empty ||
            string.IsNullOrWhiteSpace(recovery.Session.OwnerId) || recovery.Session.OwnerId.Length > 128)
            throw new ArgumentException("Invalid push grant recovery");
        bool stopped;
        lock (_gate)
        {
            // A missing session is proof only on the exact server process that
            // issued it. A new server at the same URL must use the SQL fence.
            stopped = recovery.Session.InstanceId == _instance && recovery.Session.OwnerId == ownership.NodeId &&
                (!_sessions.TryGetValue(recovery.Session.SessionId, out var s) ||
                    (s.Closing || recovery.Grant.Sequence <= s.Sequence) &&
                    !s.Pending.ContainsKey(recovery.Grant.Sequence));
        }
        return await partitions.IsPushGrantRetiredAsync(recovery, stopped, ct);
    }
}

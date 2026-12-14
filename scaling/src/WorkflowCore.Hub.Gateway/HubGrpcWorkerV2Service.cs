using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Grpc;
using V2 = WorkflowCore.Hub.Grpc.V2;

namespace WorkflowCore.Hub.Gateway;

/// <summary>Projects typed control messages onto the existing distributed matching session.</summary>
public sealed partial class HubGrpcWorkerV2Service(IServiceProvider services) : V2.WorkerTransport.WorkerTransportBase
{
    public override Task Control(IAsyncStreamReader<V2.ControlRequest> input,
        IServerStreamWriter<V2.ControlReply> output, ServerCallContext context) =>
        new HubGrpcWorkerService(services).Control(new ControlInput(input), new ControlOutput(output), context);

    private sealed class ControlInput(IAsyncStreamReader<V2.ControlRequest> input) : IAsyncStreamReader<Frame>
    {
        public Frame Current { get; private set; } = null!;

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (!await input.MoveNext(cancellationToken))
                return false;
            var request = input.Current;
            Current = request.CommandCase switch
            {
                V2.ControlRequest.CommandOneofCase.Register =>
                    WorkerWire.Pack("register-distributed", Registration(request.Register)),
                V2.ControlRequest.CommandOneofCase.GrantBatch =>
                    WorkerWire.Pack("distributed-grants", request.GrantBatch.Grants.Select(Grant).ToArray()),
                _ => throw Invalid("Unsupported typed control request")
            };
            return true;
        }
    }

    private sealed class ControlOutput(IServerStreamWriter<V2.ControlReply> output) : IServerStreamWriter<Frame>
    {
        public WriteOptions? WriteOptions
        {
            get => output.WriteOptions;
            set => output.WriteOptions = value;
        }

        public Task WriteAsync(Frame message) => output.WriteAsync(Reply(message));
        public Task WriteAsync(Frame message, CancellationToken cancellationToken) =>
            output.WriteAsync(Reply(message), cancellationToken);
    }

    private static HubPushProcessorRegistration Registration(V2.Register registration)
    {
        if (registration.Workflows.Any(definition => definition.PortableFormatVersion != 1 ||
            !definition.DefinitionId.StartsWith("portable-", StringComparison.Ordinal)))
            throw Invalid("Unsupported typed workflow capability");

        var activities = registration.Activities.GroupBy(activity => activity.HubId)
            .Select(group => new HubPushCapabilities(group.Key, HubPushTaskKind.Activity,
                group.Select(activity => new HubCapability(group.Key, activity.ActivityType,
                    ReadInt(activity.ActivityVersion))).ToArray()));
        var workflows = registration.Workflows.GroupBy(definition => definition.HubId)
            .Select(group => new HubPushCapabilities(group.Key, HubPushTaskKind.Workflow,
                [new HubCapability(group.Key, "__native_workflow__", 1)],
                group.Select(definition => new HubWorkflowCapability(group.Key,
                    definition.DefinitionId, ReadInt(definition.Version))).ToArray()));

        return new(ParseId(registration.ProcessorId), ReadInt(registration.PartitionCount),
            ReadInt(registration.ActivitySlots), ReadInt(registration.WorkflowSlots), activities.Concat(workflows).ToArray());
    }

    private static HubPushGrantRecovery Grant(V2.Grant grant)
    {
        var owner = grant.OwnerSession ?? throw Invalid("Missing grant owner session");
        return new(new(ParseId(owner.SessionId), ParseId(owner.InstanceId), owner.OwnerId),
            new(grant.Sequence, grant.HubId, ReadInt(grant.Partition), grant.OwnerEpoch,
                grant.Lane switch
                {
                    V2.Lane.Activity => HubPushTaskKind.Activity,
                    V2.Lane.Workflow => HubPushTaskKind.Workflow,
                    _ => throw Invalid("Invalid typed grant lane")
                }, ReadInt(grant.Credits)));
    }

    private static V2.ControlReply Reply(Frame frame) => frame.Kind switch
    {
        "ready" => new() { Ready = Session(WorkerWire.Read<HubPushOwnerSession>(frame)) },
        "topology" => new() { Topology = Topology(WorkerWire.Read<HubConnectivityRoute[]>(frame)) },
        "assignment" => new() { Assignment = Assignment(WorkerWire.Read<HubPushGrantResult>(frame)) },
        "pulse" => new() { Pulse = new() },
        _ => throw new InvalidOperationException("Unknown distributed control reply")
    };

    private static V2.Session Session(HubPushOwnerSession session) => new()
    {
        SessionId = session.SessionId.ToString(),
        InstanceId = session.InstanceId.ToString(),
        OwnerId = session.OwnerId
    };

    private static V2.Topology Topology(IEnumerable<HubConnectivityRoute> routes)
    {
        var topology = new V2.Topology();
        topology.Routes.AddRange(routes.Select(route => new V2.Route
        {
            HubId = route.HubId, Partition = checked((uint)route.Partition), OwnerEpoch = route.OwnerEpoch,
            LeaseUntil = Timestamp.FromDateTime(route.LeaseUntil.ToUniversalTime()), OwnerSession = Session(route.Session)
        }));
        return topology;
    }

    private static V2.Assignment Assignment(HubPushGrantResult result)
    {
        var grant = result.Grant;
        var assignment = new V2.Assignment
        {
            SessionId = result.SessionId.ToString(),
            Uncertain = result.Uncertain,
            Grant = new()
            {
                Sequence = grant.Sequence, HubId = grant.HubId, Partition = checked((uint)grant.Partition),
                OwnerEpoch = grant.OwnerEpoch, Credits = checked((uint)grant.Credits),
                Lane = grant.Kind == HubPushTaskKind.Workflow ? V2.Lane.Workflow : V2.Lane.Activity
            }
        };
        assignment.Tasks.AddRange(result.Tasks.Select(task => LeaseTask(task, result.SessionId, grant.Sequence)));
        return assignment;
    }

    private static V2.Task LeaseTask(HubLeasedTask task, Guid sessionId, long sequence)
    {
        var lease = new V2.Task
        {
            HubId = task.HubId, PartitionId = checked((uint)task.PartitionId), Attempt = checked((uint)task.Attempts),
            WorkflowId = task.WorkflowId?.ToString() ?? "",
            Lease = new() { TaskId = task.Id.ToString(), WorkerId = FormattableString.Invariant($"push:{sessionId:N}:{sequence}"), Epoch = task.Epoch },
            LeaseUntil = Timestamp.FromDateTime(task.LeaseUntil.ToUniversalTime())
        };
        if (task.TaskType == "__native_workflow__")
            lease.Workflow = new() { TaskVersion = checked((uint)task.Version) };
        else
            lease.Activity = new()
            {
                Identity = new() { HubId = task.HubId, ActivityType = task.TaskType, ActivityVersion = checked((uint)task.Version) },
                InputJson = ByteString.CopyFromUtf8(task.Payload.GetRawText())
            };
        return lease;
    }

    private static int ReadInt(uint value) => value <= int.MaxValue
        ? (int)value : throw Invalid("Typed control integer exceeds the supported range");

    private static Guid ParseId(string id) => Guid.TryParse(id, out var value)
        ? value : throw Invalid("Invalid typed control identity");

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));
}

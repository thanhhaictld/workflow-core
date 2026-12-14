using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Grpc;
using V2 = WorkflowCore.Hub.Grpc.V2;

namespace WorkflowCore.Hub.Gateway;

public sealed partial class HubGrpcWorkerV2Service
{
    public override Task Execution(IAsyncStreamReader<V2.ExecutionRequest> input,
        IServerStreamWriter<V2.ExecutionReply> output, ServerCallContext context)
    {
        var operations = new ConcurrentDictionary<string, string>(StringComparer.Ordinal);
        return new HubGrpcWorkerService(services).Execution(
            new ExecutionInput(input, operations), new ExecutionOutput(output, operations), context);
    }

    private sealed class ExecutionInput(IAsyncStreamReader<V2.ExecutionRequest> input,
        ConcurrentDictionary<string, string> operations) : IAsyncStreamReader<Frame>
    {
        public Frame Current { get; private set; } = null!;

        public async Task<bool> MoveNext(CancellationToken token)
        {
            if (!await input.MoveNext(token))
                return false;
            var request = input.Current;
            Current = request.CommandCase switch
            {
                V2.ExecutionRequest.CommandOneofCase.Attach => WorkerWire.Pack("attach",
                    new HubPushOwnerSession(ParseId(request.Attach.SessionId), ParseId(request.Attach.InstanceId),
                        request.Attach.OwnerId)),
                V2.ExecutionRequest.CommandOneofCase.RuntimeRead => WorkerWire.Pack("runtime", null,
                    request.CorrelationId, request.RuntimeRead.WorkflowId),
                V2.ExecutionRequest.CommandOneofCase.Commit => WorkerWire.Pack("commit", Commit(request.Commit),
                    request.CorrelationId, request.Commit.WorkflowId),
                V2.ExecutionRequest.CommandOneofCase.Complete => WorkerWire.Pack("complete", Completion(request.Complete),
                    request.CorrelationId, request.Complete.Lease.TaskId),
                V2.ExecutionRequest.CommandOneofCase.Heartbeat => Heartbeat(request),
                V2.ExecutionRequest.CommandOneofCase.Fail => Failure(request),
                V2.ExecutionRequest.CommandOneofCase.QueryRetirement => WorkerWire.Pack("retired", Grant(request.QueryRetirement),
                    request.CorrelationId, request.QueryRetirement.OwnerSession.SessionId),
                _ => throw Invalid("Unsupported typed execution request")
            };
            if (Current.Kind != "attach" &&
                (!Guid.TryParse(Current.Correlation, out _) || !operations.TryAdd(Current.Correlation, Current.Kind)))
                throw Invalid("Invalid or repeated typed execution correlation");
            return true;
        }
    }

    private sealed class ExecutionOutput(IServerStreamWriter<V2.ExecutionReply> output,
        ConcurrentDictionary<string, string> operations) : IServerStreamWriter<Frame>
    {
        public WriteOptions? WriteOptions
        {
            get => output.WriteOptions;
            set => output.WriteOptions = value;
        }

        public Task WriteAsync(Frame frame) => WriteAsync(frame, CancellationToken.None);

        public Task WriteAsync(Frame frame, CancellationToken token)
        {
            if (frame.Kind == "ready")
                return output.WriteAsync(new() { Ready = Session(WorkerWire.Read<HubPushOwnerSession>(frame)) }, token);
            if (!operations.TryRemove(frame.Correlation, out var operation))
                throw new InvalidOperationException("Unexpected typed execution acknowledgement");

            var reply = new V2.ExecutionReply { CorrelationId = frame.Correlation, Code = Result(frame.Status) };
            if (reply.Code == V2.ResultCode.Ok)
            {
                if (operation == "runtime")
                    reply.Runtime = Runtime(WorkerWire.Read<HubNativeRuntime>(frame));
                if (operation == "commit")
                    reply.Committed = new() { Revision = WorkerWire.Read<HubTransitionResult>(frame).Revision };
                if (operation == "retired")
                    reply.Retired = WorkerWire.Read<bool>(frame);
            }
            return output.WriteAsync(reply, token);
        }
    }

    private static Frame Heartbeat(V2.ExecutionRequest request)
    {
        var lease = request.Heartbeat.Lease ?? throw Invalid("Missing heartbeat lease");
        return WorkerWire.Pack("heartbeat", new HubTaskHeartbeatRequest(lease.WorkerId, lease.Epoch),
            request.CorrelationId, lease.TaskId);
    }

    private static Frame Failure(V2.ExecutionRequest request)
    {
        var failure = request.Fail;
        var lease = failure.Lease ?? throw Invalid("Missing failure lease");
        return WorkerWire.Pack("fail", new HubTaskFailureRequest(lease.WorkerId, lease.Epoch,
                failure.Reason, failure.HasRetryDelaySeconds ? ReadInt(failure.RetryDelaySeconds) : 2),
            request.CorrelationId, lease.TaskId);
    }

    private static V2.ResultCode Result(int status) => status switch
    {
        >= 200 and < 300 => V2.ResultCode.Ok,
        404 => V2.ResultCode.NotFound,
        409 => V2.ResultCode.StaleLease,
        >= 500 => V2.ResultCode.TemporarilyUnavailable,
        _ => V2.ResultCode.BadRequest
    };

    private static HubTaskResultRequest Completion(V2.Completion completion)
    {
        var lease = completion.Lease ?? throw Invalid("Missing completion lease");
        return new(lease.WorkerId, lease.Epoch, completion.ResultCase switch
        {
            V2.Completion.ResultOneofCase.StandaloneJson => ParseJson(completion.StandaloneJson),
            V2.Completion.ResultOneofCase.Activity => ActivityResult(completion.Activity),
            _ => throw Invalid("Missing typed activity outcome")
        });
    }

    private static JsonElement ActivityResult(V2.ActivityReply reply)
    {
        var result = new Dictionary<string, object?>
        {
            ["dispatchKey"] = reply.DispatchKey,
            ["outputs"] = null, ["result"] = null, ["error"] = null
        };
        switch (reply.OutcomeCase)
        {
            case V2.ActivityReply.OutcomeOneofCase.Success:
                result["outputs"] = ParseJson(reply.Success.OutputsJson);
                result["result"] = new { proceed = true };
                if (!reply.Success.DataJson.IsEmpty)
                    result["activityData"] = ParseJson(reply.Success.DataJson);
                break;
            case V2.ActivityReply.OutcomeOneofCase.Failure when reply.Failure.Message.Length > 0:
                result["error"] = reply.Failure.Message;
                break;
            default:
                throw Invalid("Missing typed activity outcome");
        }
        return JsonSerializer.SerializeToElement(result);
    }

    private static HubNativeCommit Commit(V2.Commit commit)
    {
        var lease = commit.Lease ?? throw Invalid("Missing commit lease");
        var snapshot = commit.Snapshot ?? throw Invalid("Missing commit snapshot");
        var activities = commit.Activities.Select(dispatch =>
        {
            var activity = dispatch.Activity ?? throw Invalid("Missing activity dispatch");
            var identity = activity.Identity ?? throw Invalid("Missing activity identity");
            return new HubNativeDispatch(activity.DispatchKey, activity.PointerId, ReadInt(dispatch.StepIndex),
                identity.ActivityType, ReadInt(identity.ActivityVersion), ParseJson(activity.InputJson),
                dispatch.NotBefore?.ToDateTime());
        }).ToArray();
        var subscriptions = commit.Subscriptions.Select(subscription => new HubNativeSubscription(
            subscription.PointerId, subscription.Name, subscription.Key,
            subscription.EffectiveAt?.ToDateTime() ?? throw Invalid("Missing subscription time"))).ToArray();
        var history = commit.History.Select(entry => new HubNativeHistory(entry.EventType, entry.PointerId,
            ReadInt(entry.StepIndex), entry.ParentId.Length == 0 ? null : entry.ParentId, entry.Scope.ToArray(),
            ReadInt(entry.Attempt), entry.DetailsJson.IsEmpty ? null : ParseJson(entry.DetailsJson))).ToArray();
        var timer = commit.Timer is null ? null : new HubNativeTimer(commit.Timer.PointerId, ReadInt(commit.Timer.StepIndex));

        return new(1, lease.WorkerId, lease.Epoch, commit.ExpectedRevision, ParseId(lease.TaskId),
            SnapshotJson(snapshot), State(commit.State), commit.RunnableNow, commit.Timer?.WakeAt?.ToDateTime(),
            commit.ConsumedInbox.ToArray(), subscriptions, activities, history, commit.ActiveDispatches.ToArray(), timer);
    }

    private static JsonElement SnapshotJson(V2.RuntimeSnapshot snapshot)
    {
        if (snapshot.FormatCase == V2.RuntimeSnapshot.FormatOneofCase.NativeJson)
            return ParseJson(snapshot.NativeJson);
        var portable = snapshot.Portable ?? throw Invalid("Missing portable snapshot");
        var data = new Dictionary<string, object?>
        {
            ["formatVersion"] = portable.FormatVersion, ["stepIndex"] = portable.StepIndex,
            ["status"] = State(portable.State), ["data"] = ParseJson(portable.DataJson)
        };
        if (portable.WakeAt is { } wakeAt)
            data["wakeAt"] = wakeAt.ToDateTime().ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);
        if (portable.Error.Length > 0)
            data["error"] = portable.Error;

        // Match the worker's snapshot field order on frozen REST replays.
        return JsonSerializer.SerializeToElement(data);
    }

    private static V2.Runtime Runtime(HubNativeRuntime runtime)
    {
        var result = new V2.Runtime
        {
            Definition = new() { HubId = runtime.HubId, DefinitionId = runtime.DefinitionId,
                Version = checked((uint)runtime.Version) },
            WorkflowId = runtime.Id.ToString(), Revision = runtime.Revision, InputJson = JsonBytes(runtime.Input),
            CreatedAt = Timestamp.FromDateTime(runtime.CreatedAt.ToUniversalTime()), State = State(runtime.Status)
        };
        if (runtime.DefinitionId.StartsWith("portable-", StringComparison.Ordinal))
            result.Definition.PortableFormatVersion = 1;
        if (runtime.Snapshot is { } snapshot)
        {
            result.Snapshot = result.Definition.PortableFormatVersion == 1
                ? new() { Portable = ReadSnapshot(snapshot) }
                : new() { NativeJson = JsonBytes(snapshot) };
        }
        foreach (var entry in runtime.Inbox)
        {
            var message = new V2.InboxEntry { Id = entry.Id, PointerId = entry.PointerId };
            if (entry.Kind == "Activity")
                message.Activity = ReadActivityResult(entry.Payload);
            else if (entry.Kind == "Event")
                message.EventJson = JsonBytes(entry.Payload);
            else
                throw new InvalidOperationException("Unknown typed inbox entry");
            result.Inbox.Add(message);
        }
        return result;
    }

    private static V2.PortableSnapshot ReadSnapshot(JsonElement snapshot)
    {
        var result = new V2.PortableSnapshot
        {
            FormatVersion = snapshot.GetProperty("formatVersion").GetUInt32(),
            StepIndex = snapshot.GetProperty("stepIndex").GetUInt32(),
            State = State(snapshot.GetProperty("status").GetString() ?? ""),
            DataJson = JsonBytes(snapshot.GetProperty("data"))
        };
        if (snapshot.TryGetProperty("wakeAt", out var wakeAt))
            result.WakeAt = Timestamp.FromDateTime(wakeAt.GetDateTime().ToUniversalTime());
        if (snapshot.TryGetProperty("error", out var error))
            result.Error = error.GetString() ?? "";
        return result;
    }

    private static V2.ActivityReply ReadActivityResult(JsonElement reply)
    {
        var result = new V2.ActivityReply { DispatchKey = reply.GetProperty("dispatchKey").GetString() ?? "" };
        if (reply.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.String)
            result.Failure = new() { Message = error.GetString() ?? "" };
        else
        {
            result.Success = new() { OutputsJson = JsonBytes(reply.GetProperty("outputs")) };
            if (reply.TryGetProperty("activityData", out var data))
                result.Success.DataJson = JsonBytes(data);
        }
        return result;
    }

    private static ByteString JsonBytes(JsonElement value) => ByteString.CopyFromUtf8(value.GetRawText());

    private static JsonElement ParseJson(ByteString bytes)
    {
        try
        {
            using var document = JsonDocument.Parse(bytes.Memory);
            return document.RootElement.Clone();
        }
        catch (JsonException)
        {
            throw Invalid("Invalid JSON in typed workflow message");
        }
    }

    private static V2.WorkflowState State(string state) => state switch
    {
        "Runnable" => V2.WorkflowState.Runnable,
        "Waiting" => V2.WorkflowState.Waiting,
        "Complete" => V2.WorkflowState.Complete,
        "Failed" => V2.WorkflowState.Failed,
        "Suspended" => V2.WorkflowState.Suspended,
        "Terminated" => V2.WorkflowState.Terminated,
        _ => throw Invalid("Unknown workflow state")
    };

    private static string State(V2.WorkflowState state) => state switch
    {
        V2.WorkflowState.Runnable => "Runnable",
        V2.WorkflowState.Waiting => "Waiting",
        V2.WorkflowState.Complete => "Complete",
        V2.WorkflowState.Failed => "Failed",
        V2.WorkflowState.Suspended => "Suspended",
        V2.WorkflowState.Terminated => "Terminated",
        _ => throw Invalid("Unknown typed workflow state")
    };
}

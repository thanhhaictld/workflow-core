using System.Text.Json;
using System.Text.Json.Serialization;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

// HTTP uses the web defaults; SSE historically uses the general defaults.
public sealed record HubHealthResponse(string Status);
public sealed record HubPublishedDefinitionResponse(string HubId, string DefinitionId,
    int Version, int Partitions, int StepCount, string? ExecutionMode, JsonElement Metadata, JsonElement? Steps);
public sealed record HubErrorResponse(string Error);
public sealed record HubRegisteredResponse(bool Registered);
public sealed record HubWorkflowStartedResponse(Guid WorkflowId);
public sealed record HubTaskEnqueuedResponse(Guid TaskId);
public sealed record HubOwnerRedirectResponse(string OwnerUrl, long OwnerEpoch);
public sealed record HubTransportDiagnosticsResponse(int PushConnected, int ReadinessConnected,
    bool CandidateEnabled, int CandidateCredits, int CandidateReservations, int CandidateUncertain,
    int CandidateBuffered, int CandidateAdmissionsActive, long PullClaims, long PullEmptyClaims,
    long PullFailedClaims, long PushClaims, long PushEmptyClaims, long PushDeliveries, long PushEndedSessions);

public sealed record HubMatchingOwnerResponse(string HubId, string OwnerId, string OwnerUrl,
    long Epoch, DateTime LeaseUntil, string ThisNode);
public sealed record HubMatchingPartitionResponse(int Partition, string OwnerId, string OwnerUrl,
    long Epoch, DateTime LeaseUntil, bool Active);
public sealed record HubMatchingPartitionsResponse(string Hub, int Partitions, string ThisNode,
    HubMatchingPartitionResponse[] Owners);

[JsonSerializable(typeof(HubOperationsSnapshot))]
[JsonSerializable(typeof(HubMatchingOwnerResponse))]
[JsonSerializable(typeof(HubMatchingPartitionsResponse))]
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web, GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(HubHealthResponse))]
[JsonSerializable(typeof(HubPublishedDefinitionResponse))]
[JsonSerializable(typeof(HubWorkflowDefinition))]
[JsonSerializable(typeof(JsonElement[]))]
[JsonSerializable(typeof(HubErrorResponse))]
[JsonSerializable(typeof(HubRegisteredResponse))]
[JsonSerializable(typeof(HubWorkflowStartedResponse))]
[JsonSerializable(typeof(HubTaskEnqueuedResponse))]
[JsonSerializable(typeof(HubOwnerRedirectResponse))]
[JsonSerializable(typeof(HubTransportDiagnosticsResponse))]
[JsonSerializable(typeof(HubActivityRegistration))]
[JsonSerializable(typeof(HubDefinitionRegistration))]
[JsonSerializable(typeof(HubWorkflowStartRequest))]
[JsonSerializable(typeof(HubNativeCommit))]
[JsonSerializable(typeof(HubNativeEvent))]
[JsonSerializable(typeof(HubNativeStatusChange))]
[JsonSerializable(typeof(HubTransitionRequest))]
[JsonSerializable(typeof(HubEnqueueRequest))]
[JsonSerializable(typeof(HubPushRegistration))]
[JsonSerializable(typeof(HubPushCapacity))]
[JsonSerializable(typeof(HubClaimRequest))]
[JsonSerializable(typeof(HubTaskHeartbeatRequest))]
[JsonSerializable(typeof(HubTaskResultRequest))]
[JsonSerializable(typeof(HubTaskFailureRequest))]
[JsonSerializable(typeof(HubPushProcessorRegistration))]
[JsonSerializable(typeof(HubPushGrant[]))]
[JsonSerializable(typeof(HubPushGrantRecovery))]
[JsonSerializable(typeof(HubPushShardLocation[]))]
[JsonSerializable(typeof(HubMatchingPartitionLease))]
[JsonSerializable(typeof(HubPushOwnerSession))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(HubPushSession))]
[JsonSerializable(typeof(HubWorkflowRuntime))]
[JsonSerializable(typeof(HubNativeRuntime))]
[JsonSerializable(typeof(HubTransitionResult))]
[JsonSerializable(typeof(HubWorkflowListPage))]
[JsonSerializable(typeof(HubWorkflowOverview))]
[JsonSerializable(typeof(string[]))]
[JsonSerializable(typeof(HubWorkflowStatus))]
[JsonSerializable(typeof(HubTaskStatus))]
[JsonSerializable(typeof(HubDatabaseDiagnostics))]
[JsonSerializable(typeof(HubWorkflowRunSummary))]
[JsonSerializable(typeof(IReadOnlyList<HubWorkflowHistoryEntry>))]
[JsonSerializable(typeof(HubWorkflowHistoryEntry[]))]
[JsonSerializable(typeof(List<HubWorkflowHistoryEntry>))]
[JsonSerializable(typeof(IReadOnlyList<HubWorkflowTraceStep>))]
[JsonSerializable(typeof(HubWorkflowTraceStep[]))]
[JsonSerializable(typeof(List<HubWorkflowTraceStep>))]
[JsonSerializable(typeof(IReadOnlyList<HubRecentRun>))]
[JsonSerializable(typeof(HubRecentRun[]))]
[JsonSerializable(typeof(List<HubRecentRun>))]
[JsonSerializable(typeof(IReadOnlyList<HubLeasedTask>))]
[JsonSerializable(typeof(HubLeasedTask[]))]
[JsonSerializable(typeof(List<HubLeasedTask>))]
public partial class HubHttpJsonContext : JsonSerializerContext { }

// Keep the lowercase name of the historical anonymous readiness notification.
internal sealed record HubReadyEvent([property: JsonPropertyName("hubId")] string HubId);
[JsonSourceGenerationOptions(GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(HubReadyEvent))]
[JsonSerializable(typeof(HubPushAssignment))]
[JsonSerializable(typeof(HubPushGrantResult))]
internal partial class HubSseJsonContext : JsonSerializerContext { }

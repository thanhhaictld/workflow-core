using System.Text.Json;
using Google.Protobuf;

namespace WorkflowCore.Hub.Grpc;

public static class WorkerWire
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    public static Frame Pack(string kind, object? payload=null, string correlation="", string resource="",int status=0)
        => new() { Kind=kind, Correlation=correlation, ResourceId=resource, Status=status,
            Payload=payload is null ? ByteString.Empty : ByteString.CopyFrom(JsonSerializer.SerializeToUtf8Bytes(payload,Json)) };
    public static T Read<T>(Frame frame) =>
        JsonSerializer.Deserialize<T>(frame.Payload.Span,Json) ?? throw new InvalidDataException("Empty worker message");
}

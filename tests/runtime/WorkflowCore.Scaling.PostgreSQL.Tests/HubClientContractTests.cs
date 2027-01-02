using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Schema;
using ClientModels = WorkflowCore.Hub.Client.Contracts;
using ServerModels = WorkflowCore.Hub;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubClientContractTests
{
    [Theory]
    [InlineData(typeof(ServerModels.HubWorkflowStartRequest), typeof(ClientModels.HubWorkflowStartRequest))]
    [InlineData(typeof(ServerModels.HubNativeEvent), typeof(ClientModels.HubNativeEvent))]
    [InlineData(typeof(ServerModels.HubNativeStatusChange), typeof(ClientModels.HubNativeStatusChange))]
    public void Client_request_matches_Hub_JSON_schema(Type server, Type client)
    {
        var options = JsonSerializerOptions.Web;
        var expected = options.GetJsonSchemaAsNode(server);
        var actual = options.GetJsonSchemaAsNode(client);
        Assert.True(JsonNode.DeepEquals(expected, actual), $"Hub: {expected}\nSDK: {actual}");
    }
}

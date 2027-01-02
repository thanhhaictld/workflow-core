using System.Text.Json;
using System.Threading.Tasks;
using WorkflowCore.Hub.Client;
using WorkflowCore.Hub.Client.Contracts;

public static class ReleaseConsumer
{
    public static Task<JsonElement> StartAsync(HubRestClient client, JsonElement input) =>
        client.StartWorkflowAsync(new HubWorkflowStartRequest("example", "order", 1, input));
}

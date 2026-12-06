using System.Security.Cryptography;
using System.Text;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using WorkflowCore.Hub.Grpc;

namespace WorkflowCore.Hub.Gateway;

public sealed class HubMatchingPeerService(IServiceProvider services) : MatchingPeer.MatchingPeerBase
{
    public override async Task<Frame> Invoke(Frame request,ServerCallContext context)
    {
        var token=Environment.GetEnvironmentVariable("WFC_HUB_PEER_TOKEN");
        if(!HubConnectivityRouter.Enabled||context.GetHttpContext().Connection.LocalPort!=5101||
            string.IsNullOrEmpty(token)||token.Length<24||
            !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes("Bearer "+token),
                Encoding.UTF8.GetBytes(context.RequestHeaders.GetValue("authorization")??"")))
            throw new RpcException(new Status(StatusCode.PermissionDenied,"Private matching transport"));
        return await services.GetRequiredService<HubConnectivityRouter>().LocalAsync(request,context.CancellationToken);
    }
}

using System.Security.Cryptography;
using System.Text;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Hub.Grpc;

namespace WorkflowCore.Hub.Gateway;

public sealed class HubMatchingPeerService(IServiceProvider services) : MatchingPeer.MatchingPeerBase
{
    public override async Task<Frame> Invoke(Frame request,ServerCallContext context)
    {
        if (HubTenantIsolation.Enabled)
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Matching peer transport is not qualified for tenant isolation"));
        var token=Environment.GetEnvironmentVariable("WFC_HUB_PEER_TOKEN");
        if(!HubConnectivityRouter.Enabled||context.GetHttpContext().Connection.LocalPort!=5103||
            string.IsNullOrEmpty(token)||token.Length<24||
            !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes("Bearer "+token),
                Encoding.UTF8.GetBytes(context.RequestHeaders.GetValue("authorization")??"")))
            throw new RpcException(new Status(StatusCode.PermissionDenied,"Private matching transport"));
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken,
            services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);
        return await services.GetRequiredService<HubConnectivityRouter>().LocalAsync(request,stop.Token);
    }
}

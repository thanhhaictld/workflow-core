using System.Security.Cryptography;
using System.Text;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Hub.Grpc;
using WorkflowCore.Hub;

namespace WorkflowCore.Hub.Gateway;

public sealed class HubMatchingPeerService(IServiceProvider services) : MatchingPeer.MatchingPeerBase
{
    public override async Task<Frame> Invoke(Frame request,ServerCallContext context)
    {
        Authorize(context);
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken,
            services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);
        return await services.GetRequiredService<HubConnectivityRouter>().LocalAsync(request,stop.Token);
    }

    private static void Authorize(ServerCallContext context)
    {
        var token=Environment.GetEnvironmentVariable("WFC_HUB_PEER_TOKEN");
        if(!HubConnectivityRouter.Enabled||context.GetHttpContext().Connection.LocalPort!=5103||
            string.IsNullOrEmpty(token)||token.Length<24||
            !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes("Bearer "+token),
                Encoding.UTF8.GetBytes(context.RequestHeaders.GetValue("authorization")??"")))
            throw new RpcException(new Status(StatusCode.PermissionDenied,"Private matching transport"));
    }

    public override async Task Admit(IAsyncStreamReader<Frame> input,IServerStreamWriter<Frame> output,ServerCallContext context)
    {
        Authorize(context);
        using var stop=CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken,
            services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);
        if(!await input.MoveNext(stop.Token)||input.Current.Kind!="open")
            throw new RpcException(new Status(StatusCode.InvalidArgument,"Logical session required"));
        var identity=WorkerWire.Read<HubPushOwnerSession>(input.Current);
        await services.GetRequiredService<HubMultiplexedPush>().StreamLogicalAsync(identity,
            async ct => {
                if(!await input.MoveNext(ct))return null;
                if(input.Current.Kind!="admit")throw new InvalidOperationException("Invalid admission frame");
                return WorkerWire.Read<HubPushGrant[]>(input.Current);
            },
            (result,ct)=>output.WriteAsync(WorkerWire.Pack("assignment",result),ct),
            ct=>output.WriteAsync(WorkerWire.Pack("ready"),ct),stop.Token);
    }
}

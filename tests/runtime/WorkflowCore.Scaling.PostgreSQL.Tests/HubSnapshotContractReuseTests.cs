using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Newtonsoft.Json.Linq;
using WorkflowCore.Models;
using WorkflowCore.RemoteExecution;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;
public sealed class HubSnapshotContractReuseTests
{
    [Fact]
    public async Task ReusedContracts_PreservePortableWireFormatAcrossConcurrentOperations()
    {
        var services=new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddWorkflow<HubNativeExecutionTests.OrdinaryWorkflow,HubNativeExecutionTests.Data>("codec");
        using var provider=services.BuildServiceProvider();
        var catalog=provider.GetRequiredService<HubNativeCatalog>();
        var original=new HubSnapshotCodec(catalog,false);
        var reused=new HubSnapshotCodec(catalog,true);
        var workflow=new WorkflowInstance{Id=Guid.NewGuid().ToString(),WorkflowDefinitionId="ordinary",Version=1,
            Data=new HubNativeExecutionTests.Data{Value=42},Status=WorkflowStatus.Runnable,CreateTime=DateTime.UtcNow};
        workflow.ExecutionPointers.Add(new ExecutionPointer{Id="pointer",StepId=0,Active=true,
            PersistenceData=new IteratorPersistenceData{ChildrenActive=true,Index=3},
            ExtensionAttributes=new Dictionary<string,object>{{"number",42}}});
        var wire=original.Encode(workflow);
        Assert.DoesNotContain("clrType",wire.GetRawText());
        Assert.DoesNotContain("$type",wire.GetRawText());
        Assert.Equal("iterator",wire.GetProperty("executionPointers")[0].GetProperty("persistenceKind").GetString());
        await Task.WhenAll(Enumerable.Range(0,64).Select(i=>Task.Run(()=>{
            var decoded=reused.DecodeWorkflow(wire,"codec");
            Assert.Equal(42,Assert.IsType<HubNativeExecutionTests.Data>(decoded.Data).Value);
            Assert.Equal(3,Assert.IsType<IteratorPersistenceData>(decoded.ExecutionPointers.Single().PersistenceData).Index);
            Assert.Equal(i,Assert.IsType<int>(original.DecodeValue(reused.EncodeValue(i))));
        })));
    }

    [Fact]
    public void UntypedObjectsRemainJsonRegardlessOfLocalCatalog()
    {
        using var provider=new ServiceCollection().AddLogging().AddPortableRuntimeForTest();
        var codec=provider.GetRequiredService<HubSnapshotCodec>();
        var json=codec.EncodeValue(new HubNativeExecutionTests.Data{Value=7});
        Assert.Equal(7,Assert.IsType<JObject>(codec.DecodeValue(json)).Value<int>("value"));
    }
}
internal static class PortableRuntimeTestServices
{
    internal static ServiceProvider AddPortableRuntimeForTest(this IServiceCollection services)
    {
        services.AddHubWorkflowRuntime();
        return services.BuildServiceProvider();
    }
}

using System.Numerics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Newtonsoft.Json.Linq;
using WorkflowCore.Hub;
using WorkflowCore.Interface;
using WorkflowCore.Models;
using WorkflowCore.RemoteExecution;
using Xunit;

namespace WorkflowCore.Scaling.PostgreSQL.Tests;

public sealed class HubNativeExecutionTests
{
    public sealed class PointerProbe { public List<string> Attempts { get; }=[]; }
    public sealed class OrdinaryStep(PointerProbe probe) : StepBody
    {
        public override ExecutionResult Run(IStepExecutionContext context)
        {probe.Attempts.Add(context.ExecutionPointer.Id);((Data)context.Workflow.Data).Value++;return ExecutionResult.Next();}
    }
    public sealed class OrdinaryWorkflow : IWorkflow<Data>
    {
        public string Id=>"ordinary";public int Version=>1;
        public void Build(IWorkflowBuilder<Data> b)=>b.StartWith<OrdinaryStep>();
    }
    [Fact]
    public async Task InitialPointerIsPersistableBeforeAnyStepAndSurvivesAnUncommittedAttempt()
    {
        var probe=new PointerProbe();var services=new ServiceCollection().AddLogging();
        services.AddSingleton(probe);services.AddTransient<OrdinaryStep>();
        services.AddHubWorkflowRuntime().AddWorkflow<OrdinaryWorkflow,Data>("tests");
        using var provider=services.BuildServiceProvider();
        var executor=provider.GetRequiredService<HubNativeExecutor>();
        var id=Guid.NewGuid();var empty=JsonSerializer.SerializeToElement(new{});
        var runtime=new HubNativeRuntime(1,id,"tests","ordinary",1,0,"Runnable",empty,null,[],DateTime.UtcNow);
        var lease=new HubLeasedTask(Guid.NewGuid(),"tests",0,"__native_workflow__",1,id,empty,1,1,DateTime.UtcNow.AddSeconds(30));
        var initialized=await executor.ExecuteAsync(runtime,lease,"worker");
        Assert.Empty(probe.Attempts);
        runtime=runtime with{Snapshot=initialized.Snapshot,Revision=1};
        // Lose the first execution's commit, then retry from the last durable snapshot.
        await executor.ExecuteAsync(runtime,lease,"worker");
        var completed=await executor.ExecuteAsync(runtime,lease with{Epoch=2},"worker");
        Assert.Equal(2,probe.Attempts.Count);Assert.Single(probe.Attempts.Distinct());
        var result=provider.GetRequiredService<HubSnapshotCodec>().Decode<WorkflowInstance>(completed.Snapshot);
        Assert.Equal(1,((Data)result.Data).Value);Assert.Equal(WorkflowStatus.Complete,result.Status);
    }

    public sealed class Unsupported : IWorkflow<object>
    {
        public string Id=>"unsupported";
        public int Version=>1;
        public void Build(IWorkflowBuilder<object> b)=>b.StartWith<WorkflowCore.Primitives.SubWorkflowStepBody>();
    }
    public sealed class ObjectWorkflow : IWorkflow<object>
    {
        public string Id=>"object";
        public int Version=>1;
        public void Build(IWorkflowBuilder<object> b)=>b.StartWith(c=>ExecutionResult.Next());
    }

    [Fact]
    public void UnimplementedSubWorkflowIsRejectedAtRegistration()
    {
        var services=new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddWorkflow<Unsupported,object>("tests");
        using var provider=services.BuildServiceProvider();
        Assert.Throws<NotSupportedException>(()=>provider.GetRequiredService<HubNativeCatalog>());
    }

    [Fact]
    public void PortableValuesNeverResolveTypesFromJson()
    {
        var services=new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddWorkflow<ObjectWorkflow,object>("tests");
        using var provider=services.BuildServiceProvider();
        var codec=provider.GetRequiredService<HubSnapshotCodec>();
        Assert.Equal(42,Assert.IsType<int>(codec.DecodeValue(codec.EncodeValue(42))));
        Assert.IsType<Newtonsoft.Json.Linq.JArray>(codec.DecodeValue(codec.EncodeValue(new[]{1,2,3})));
        var value=codec.EncodeValue(new Signal());
        Assert.Equal("typed",value.GetProperty("text").GetString());
        Assert.DoesNotContain("clrType",value.GetRawText());
        var hostile=JsonSerializer.SerializeToElement(new Dictionary<string,object>{["$type"]="System.Diagnostics.Process, System.Diagnostics.Process",["text"]="safe"});
        Assert.IsType<Newtonsoft.Json.Linq.JObject>(codec.DecodeValue(hostile));
        Assert.Equal("safe",((Signal)codec.Decode(hostile,typeof(Signal))!).Text);
    }

    public sealed class EchoPayload : StepBody
    {
        public object? Value { get; set; }
        public override ExecutionResult Run(IStepExecutionContext context) => ExecutionResult.Next();
    }

    [Fact]
    public async Task PortableFixtureRestoresOpaqueKeysAndExactIntegers()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddWorkflow<ObjectWorkflow, object>("tests")
            .AddActivity<EchoPayload>("tests", "echo", 1, activity => activity
                .Input(step => step.Value).Output(step => step.Value));
        using var provider = services.BuildServiceProvider();
        var codec = provider.GetRequiredService<HubSnapshotCodec>();
        using var fixture = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "portable-contract.json")));
        var root = fixture.RootElement;
        var snapshot = root.GetProperty("snapshot");
        var workflow = codec.DecodeWorkflow(snapshot, "tests");

        var pointer = Assert.Single(workflow.ExecutionPointers);
        Assert.Equal("2026-12-14T00:00:00+07:00", pointer.EventData);
        Assert.Equal("2026-12-14T00:00:00+07:00",
            Assert.IsType<JObject>(pointer.PersistenceData).Value<string>("ResumeAt"));

        var data = codec.Encode(workflow).GetProperty("data");
        Assert.Equal(ulong.MaxValue, data.GetProperty("OrderID").GetUInt64());
        Assert.Equal(9007199254740993L, data.GetProperty("orderID").GetInt64());
        Assert.Equal("System.Diagnostics.Process, System.Diagnostics.Process", data.GetProperty("$type").GetString());
        Assert.Equal(new BigInteger(ulong.MaxValue),
            Assert.IsType<BigInteger>(codec.DecodeValue(data.GetProperty("OrderID"))));

        var dictionary = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["OrderID"] = 1,
            ["orderID"] = 2
        };
        Assert.Equal(1, codec.EncodeValue(dictionary).GetProperty("OrderID").GetInt32());
        Assert.Equal(2, codec.EncodeValue(dictionary).GetProperty("orderID").GetInt32());
        var executor = provider.GetRequiredService<HubNativeExecutor>();
        var task = new HubLeasedTask(Guid.NewGuid(), "tests", 0, "echo", 1, null,
            JsonSerializer.SerializeToElement(new { value = data }), 1, 1, DateTime.UtcNow.AddSeconds(30));
        var output = (await executor.ExecuteActivityAsync(task)).GetProperty("value");
        Assert.True(JsonElement.DeepEquals(data, output));

        task = task with { Payload = JsonSerializer.SerializeToElement(new { value = data.GetProperty("OrderID") }) };
        Assert.Equal(ulong.MaxValue, (await executor.ExecuteActivityAsync(task)).GetProperty("value").GetUInt64());
    }
    [Fact]
    public void SharedFixtureDefinesPortableActivityBusinessFailureEnvelope()
    {
        using var fixture = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "portable-contract.json")));
        var failure = fixture.RootElement.GetProperty("activityFailure");
        Assert.Equal("pointer-17:dispatch-2", failure.GetProperty("dispatchKey").GetString());
        Assert.Equal(JsonValueKind.Null, failure.GetProperty("outputs").ValueKind);
        Assert.Equal(JsonValueKind.Null, failure.GetProperty("result").ValueKind);
        Assert.Equal("business rule rejected", failure.GetProperty("error").GetString());
    }

    public sealed class Clock : IDateTimeProvider
    {
        public DateTime UtcNow { get; set; } = new(2026,11,4,0,0,0,DateTimeKind.Utc);
        public DateTime Now => UtcNow;
    }
    public sealed class Data
    {
        public string NativeValue { get; set; }="a domain property, not a transport envelope";
        public int Value { get; set; }
        public int Other { get; set; }
        public bool Compensated { get; set; }
        public string? Event { get; set; }
        public Signal? Signal { get; set; }
    }
    public sealed class Signal { public string Text { get; set; }="typed"; }
    public sealed class Increment : StepBody
    {
        public int Value { get; set; }
        public override ExecutionResult Run(IStepExecutionContext context) { Value++;return ExecutionResult.Next(); }
    }
    public sealed class FailOnce : StepBody
    {
        public override ExecutionResult Run(IStepExecutionContext context)
        {
            if(context.ExecutionPointer.RetryCount==0)throw new InvalidOperationException("retry me");
            ((Data)context.Workflow.Data).Value++;
            return ExecutionResult.Next();
        }
    }
    public sealed class AlwaysFail : StepBody
    {
        public override ExecutionResult Run(IStepExecutionContext context) =>
            throw new InvalidOperationException("suspend this workflow");
    }
    public sealed class SuspendWorkflow : IWorkflow<Data>
    {
        public string Id=>"suspend";public int Version=>1;
        public void Build(IWorkflowBuilder<Data> b)=>b.StartWith<AlwaysFail>()
            .OnError(WorkflowErrorHandling.Suspend,TimeSpan.FromSeconds(1));
    }
    public sealed class Scenarios(string scenario) : IWorkflow<Data>
    {
        public string Id => "semantics-"+scenario;
        public int Version => 2;
        public void Build(IWorkflowBuilder<Data> b)
        {
            switch(scenario)
            {
                case "mapping":
                    b.StartWith<Increment>().Input(s=>s.Value,d=>d.Value).Output(d=>d.Value,s=>s.Value)
                        .Then(c=>{((Data)c.Workflow.Data).Other=7;return ExecutionResult.Next();});break;
                case "branch-loop":
                    b.StartWith(c=>ExecutionResult.Next()).If(d=>d.Value==0).Do(t=>t
                        .StartWith<Increment>().Input(s=>s.Value,d=>d.Value).Output(d=>d.Value,s=>s.Value))
                        .While(d=>d.Value<3).Do(t=>t.StartWith<Increment>()
                            .Input(s=>s.Value,d=>d.Value).Output(d=>d.Value,s=>s.Value));break;
                case "parallel":
                    b.StartWith(c=>ExecutionResult.Next()).Parallel()
                        .Do(t=>t.StartWith(c=>{((Data)c.Workflow.Data).Value=3;return ExecutionResult.Next();}))
                        .Do(t=>t.StartWith(c=>{((Data)c.Workflow.Data).Other=9;return ExecutionResult.Next();})).Join();break;
                case "foreach":
                    b.StartWith(c=>ExecutionResult.Next()).ForEach(d=>new[]{1,2,3}).Do(t=>t.StartWith(c=>
                        {((Data)c.Workflow.Data).Value+=(int)c.Item;return ExecutionResult.Next();}));break;
                case "delay":
                    b.StartWith(c=>ExecutionResult.Next()).Delay(d=>TimeSpan.FromMilliseconds(3))
                        .Then(c=>{((Data)c.Workflow.Data).Value=1;return ExecutionResult.Next();});break;
                case "schedule":
                    b.StartWith(c=>ExecutionResult.Next()).Schedule(d=>TimeSpan.FromMilliseconds(3)).Do(t=>t
                        .StartWith(c=>{((Data)c.Workflow.Data).Value=1;return ExecutionResult.Next();}));break;
                case "recurrence":
                    b.StartWith(c=>ExecutionResult.Next()).Recur(d=>TimeSpan.FromMilliseconds(3),d=>d.Value>=3).Do(t=>t
                        .StartWith(c=>{((Data)c.Workflow.Data).Value++;return ExecutionResult.Next();}));break;
                case "retry":
                    b.StartWith<FailOnce>().OnError(WorkflowErrorHandling.Retry,TimeSpan.FromMilliseconds(3));break;
                case "compensation":
                    b.StartWith(c=>ExecutionResult.Next()).Saga(t=>t
                        .StartWith(c=>{((Data)c.Workflow.Data).Value++;return ExecutionResult.Next();})
                            .CompensateWith(c=>{((Data)c.Workflow.Data).Compensated=true;})
                        .Then(c=>throw new InvalidOperationException("compensate")));break;
                case "event":
                case "null-event":
                    b.StartWith(c=>ExecutionResult.Next()).WaitFor("approved",d=>"key",d=>DateTime.UnixEpoch)
                        .Output(d=>d.Event,s=>s.EventData);break;
                case "typed-event":
                    b.StartWith(c=>ExecutionResult.Next()).WaitFor("approved",d=>"key",d=>DateTime.UnixEpoch)
                        .Output(d=>d.Signal,s=>s.EventData);break;
                case "cancel":
                    b.StartWith(c=>ExecutionResult.Next()).Parallel()
                        .Do(t=>t.StartWith(c=>ExecutionResult.Next()).WaitFor("unused",d=>"key",null,d=>d.Value>0))
                        .Do(t=>t.StartWith(c=>{((Data)c.Workflow.Data).Value=1;return ExecutionResult.Next();})).Join();break;
                default:throw new ArgumentException(scenario);
            }
        }
    }

    [Theory]
    [InlineData("mapping")]
    [InlineData("branch-loop")]
    [InlineData("parallel")]
    [InlineData("foreach")]
    [InlineData("delay")]
    [InlineData("schedule")]
    [InlineData("recurrence")]
    [InlineData("retry")]
    [InlineData("compensation")]
    [InlineData("event")]
    [InlineData("typed-event")]
    [InlineData("null-event")]
    [InlineData("cancel")]
    public async Task NativeSnapshotsMatchUpstreamDataAndPointerStructure(string scenario)
    {
        var workflow=new Scenarios(scenario);
        var services=new ServiceCollection().AddLogging();
        services.AddSingleton(workflow);
        services.AddHubWorkflowRuntime().AddWorkflow<Scenarios,Data>("tests");
        var clock=new Clock();services.AddSingleton<IDateTimeProvider>(clock);
        using var native=services.BuildServiceProvider();
        var catalog=native.GetRequiredService<HubNativeCatalog>();
        var codec=native.GetRequiredService<HubSnapshotCodec>();
        var id=Guid.NewGuid();
        var runtime=new HubNativeRuntime(1,id,"tests",workflow.Id,2,0,"Runnable",
            JsonSerializer.SerializeToElement(new Data()),null,[],DateTime.UtcNow);
        WorkflowInstance? actual=null;
        for(var iteration=0;iteration<200;iteration++)
        {
            var task=new HubLeasedTask(Guid.NewGuid(),"tests",0,"__native_workflow__",1,id,JsonSerializer.SerializeToElement(new{}),1,1,DateTime.UtcNow.AddMinutes(1));
            var decision=await native.GetRequiredService<HubNativeExecutor>().ExecuteAsync(runtime,task,"tests");
            actual=codec.Decode<WorkflowInstance>(decision.Snapshot);
            if(actual.Status==WorkflowStatus.Complete)break;
            var inbox=decision.Subscriptions.Select((s,i)=>new HubNativeMessage(iteration*100+i,s.PointerId,"Event",
                scenario=="typed-event"?codec.EncodeValue(new Signal()):JsonSerializer.SerializeToElement(scenario=="null-event"?null:"accepted"))).ToArray();
            runtime=runtime with{Revision=iteration+1,Snapshot=decision.Snapshot,Inbox=inbox};
            if(!decision.Runnable && decision.WakeAt is DateTime deadline)
            {
                Assert.True(deadline-clock.UtcNow<TimeSpan.FromSeconds(1),JsonSerializer.Serialize(decision.History));
                clock.UtcNow=deadline.AddTicks(1);
            }
        }
        Assert.Equal(WorkflowStatus.Complete,actual!.Status);
        // Execute the identical definition with the upstream executor, without the adapter or serialization.
        var upstreamServices=new ServiceCollection().AddLogging();upstreamServices.AddWorkflow();
        var upstreamClock=new Clock();upstreamServices.AddSingleton<IDateTimeProvider>(upstreamClock);
        using var upstream=upstreamServices.BuildServiceProvider();
        var registry=upstream.GetRequiredService<IWorkflowRegistry>();registry.RegisterWorkflow(workflow);
        var definition=registry.GetDefinition(workflow.Id,2);
        var expected=new WorkflowInstance{Id=Guid.NewGuid().ToString(),WorkflowDefinitionId=workflow.Id,Version=2,
            Data=new Data(),CreateTime=DateTime.UtcNow,Status=WorkflowStatus.Runnable};
        expected.ExecutionPointers.Add(upstream.GetRequiredService<IExecutionPointerFactory>().BuildGenesisPointer(definition));
        for(var i=0;i<200 && expected.Status!=WorkflowStatus.Complete;i++)
        {
            var outcome=await upstream.GetRequiredService<IWorkflowExecutor>().Execute(expected);
            foreach(var subscription in outcome.Subscriptions)
            {
                var pointer=expected.ExecutionPointers.FindById(subscription.ExecutionPointerId);
                pointer.EventPublished=true;pointer.EventData=scenario=="typed-event"?new Signal():scenario=="null-event"?null:"accepted";pointer.Active=true;
            }
            if(expected.NextExecution is >0 && expected.NextExecution>=upstreamClock.UtcNow.Ticks)
            {
                Assert.True(expected.NextExecution-upstreamClock.UtcNow.Ticks<TimeSpan.FromSeconds(1).Ticks,JsonSerializer.Serialize(outcome.Errors));
                upstreamClock.UtcNow=new DateTime(expected.NextExecution.Value+1,DateTimeKind.Utc);
            }
        }
        Assert.Equal(WorkflowStatus.Complete,expected.Status);
        Assert.Equal(JsonSerializer.Serialize((Data)expected.Data),JsonSerializer.Serialize((Data)actual.Data));
        string[] Structure(WorkflowInstance instance)=>instance.ExecutionPointers
            .Select(p=>$"{p.StepId}:{p.Status}:{p.Active}:{p.RetryCount}:{p.Scope.Count}:{p.Children.Count}").Order().ToArray();
        Assert.Equal(Structure(expected),Structure(actual));
    }

    [Fact]
    public async Task ThrowingStepSuspendsAndRecordsNativeErrorHistoryWithoutWorkflowHost()
    {
        var services=new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime().AddWorkflow<SuspendWorkflow,Data>("tests");
        using var provider=services.BuildServiceProvider();
        var executor=provider.GetRequiredService<HubNativeExecutor>();
        var codec=provider.GetRequiredService<HubSnapshotCodec>();
        var id=Guid.NewGuid();
        var runtime=new HubNativeRuntime(1,id,"tests","suspend",1,0,"Runnable",
            JsonSerializer.SerializeToElement(new Data()),null,[],DateTime.UtcNow);
        var task=new HubLeasedTask(Guid.NewGuid(),"tests",0,"__native_workflow__",1,id,
            JsonSerializer.SerializeToElement(new{}),1,1,DateTime.UtcNow.AddSeconds(30));
        var initialized=await executor.ExecuteAsync(runtime,task,"worker");
        runtime=runtime with{Snapshot=initialized.Snapshot,Revision=1};

        var decision=await executor.ExecuteAsync(runtime,task,"worker");
        var workflow=codec.Decode<WorkflowInstance>(decision.Snapshot);
        Assert.Equal(WorkflowStatus.Suspended,workflow.Status);
        Assert.Contains(decision.History,item=>item.EventType=="WorkflowError");
        Assert.Contains(decision.History,item=>item.EventType=="WorkflowSuspended");
        Assert.Null(provider.GetService<IWorkflowHost>());
    }

    [Fact]
    public void EngineOnlyRegistrationResolvesProcessorServicesWithoutEmbeddedHostOrProviders()
    {
        var services=new ServiceCollection().AddLogging();services.AddHubWorkflowRuntime();
        using var provider=services.BuildServiceProvider();
        Assert.Empty(provider.GetServices<IBackgroundTask>());
        Assert.Null(provider.GetService<IWorkflowHost>());
        Assert.Null(provider.GetService<WorkflowOptions>());
        Assert.Null(provider.GetService<IPersistenceProvider>());
        Assert.Null(provider.GetService<IQueueProvider>());
        Assert.Null(provider.GetService<IDistributedLockProvider>());
        Assert.Null(provider.GetService<ISyncWorkflowRunner>());
        Assert.NotNull(provider.GetRequiredService<IWorkflowRegistry>());
        Assert.NotNull(provider.GetRequiredService<IWorkflowExecutor>());
        Assert.NotNull(provider.GetRequiredService<IStepExecutor>());
        Assert.NotNull(provider.GetRequiredService<IExecutionPointerFactory>());
        Assert.NotNull(provider.GetRequiredService<IExecutionResultProcessor>());
        Assert.NotNull(provider.GetRequiredService<ICancellationProcessor>());
        Assert.NotNull(provider.GetRequiredService<IWorkflowMiddlewareRunner>());
    }

    [Fact]
    public void RegistrationOnlyPreservesProcessorOptionsWithoutStartingExecutionWorkers()
    {
        var services=new ServiceCollection().AddLogging();
        services.AddHubWorkflowRuntime(options=>
        {
            options.RegisterOnly=true;
            options.WorkflowConcurrency=3;
            options.ActivityConcurrency=5;
            options.ErrorRetryInterval=TimeSpan.FromSeconds(9);
        }).AddWorkflow<ObjectWorkflow,object>("tests");
        using var provider=services.BuildServiceProvider();
        var options=provider.GetRequiredService<HubRuntimeOptions>();
        Assert.Equal(3,options.WorkflowConcurrency);
        Assert.Equal(5,options.ActivityConcurrency);
        Assert.Equal(TimeSpan.FromSeconds(9),options.ErrorRetryInterval);
        Assert.Equal(TimeSpan.FromSeconds(9),provider.GetRequiredService<WorkflowEngineOptions>().ErrorRetryInterval);
        Assert.Null(provider.GetService<HubNativeWorkflowWorker>());
        Assert.Null(provider.GetService<HubNativeActivityWorker>());
        Assert.NotNull(provider.GetRequiredService<HubNativeCatalog>());
    }
}

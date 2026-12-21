using System.Linq.Expressions;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Hub;
using WorkflowCore.Hub.Client;
using WorkflowCore.Interface;
using WorkflowCore.Models;

namespace WorkflowCore.RemoteExecution;

public sealed class HubRuntimeOptions
{
    public string HubUrl { get; set; } = Environment.GetEnvironmentVariable("WFC_HUB_URL") ?? "http://localhost:5100";
    public string Token { get; set; } = Environment.GetEnvironmentVariable("WFC_HUB_AUTH_TOKEN") ?? "";
    public bool AllowInsecureHttp { get; set; } = Environment.GetEnvironmentVariable("WFC_HUB_ALLOW_INSECURE_HTTP")=="true";
    public HubProcessorTopology? Topology { get; set; } = HubProcessorTopology.FromEnvironment();
    public string? TopologyCredential { get; set; } = Environment.GetEnvironmentVariable("WFC_PROCESSOR_TOPOLOGY_KEY");
    public int WorkflowConcurrency { get; set; } = 8;
    public int ActivityConcurrency { get; set; } = 16;
    public string? WorkerHub { get; set; } = Environment.GetEnvironmentVariable("WFC_HUB_WORKER_HUB");
    // Opt-in processor-side cap. Applies independently to workflow and
    // activity lanes, including long-poll demand; 0 keeps legacy settings.
    public int WorkerConcurrencyCap { get; set; } =
        int.TryParse(Environment.GetEnvironmentVariable("WFC_HUB_WORKER_MAX_INFLIGHT_PER_LANE"),
            out var laneCap) ? laneCap : 0;
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);
    public bool PushEnabled { get; set; } =
        Environment.GetEnvironmentVariable("WFC_HUB_PUSH_ENABLED") is "true" or "1" or "True";
    public string[] PushTrustedOwners { get; set; } =
        (Environment.GetEnvironmentVariable("WFC_HUB_PUSH_TRUSTED_OWNERS") ?? "")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    // Every processor and Hub replica must use the same count. The Hub also
    // enforces an immutable per-namespace count stored in PostgreSQL.
    public int MatchingPartitions { get; set; } =
        int.TryParse(Environment.GetEnvironmentVariable("WFC_HUB_MATCHING_PARTITIONS"),
            out var count) ? count : 1;
    public TimeSpan ErrorRetryInterval { get; set; } = TimeSpan.FromSeconds(60);
    public bool RegisterOnly { get; set; }
    public bool SequentialVersionOneCompatibility { get; set; }
}

public sealed class HubActivityOptions<TStep> where TStep : class, IStepBody
{
    internal List<PropertyInfo> Inputs { get; } = [];
    internal List<PropertyInfo> Outputs { get; } = [];
    internal List<PropertyInfo> SequentialOutputs { get; } = [];
    internal PropertyInfo? ResultProperty { get; private set; }
    internal PropertyInfo? ParametersProperty { get; private set; }
    public int Partitions { get; set; } = 32;
    public HubProcessorAffinity? Affinity { get; set; }
    public Func<JsonElement, HubProcessorAffinity?>? ResolveAffinity { get; set; }
    public HubActivityOptions<TStep> Input<T>(Expression<Func<TStep,T>> property) { Inputs.Add(Property(property));return this; }
    public HubActivityOptions<TStep> Output<T>(Expression<Func<TStep,T>> property) { Outputs.Add(Property(property));return this; }
    public HubActivityOptions<TStep> SequentialOutput<T>(Expression<Func<TStep,T>> property) { SequentialOutputs.Add(Property(property));return this; }
    public HubActivityOptions<TStep> ActivityResult<T>(Expression<Func<TStep,T>> property)
    { ResultProperty=Property(property);return this; }
    public HubActivityOptions<TStep> ActivityParameters<T>(Expression<Func<TStep,T>> property)
    { ParametersProperty=Property(property);if(!Inputs.Contains(ParametersProperty))Inputs.Add(ParametersProperty);return this; }
    private static PropertyInfo Property(LambdaExpression expression)
    {
        if(expression.Body is not MemberExpression { Member: PropertyInfo p, Expression: ParameterExpression } ||
           p.GetMethod?.IsPublic!=true || p.SetMethod?.IsPublic!=true || p.GetIndexParameters().Length!=0)
            throw new ArgumentException("Select a public readable/writable step property");
        return p;
    }
}

internal sealed record HubWorkflowRegistration(string HubId, int Partitions, Type WorkflowType, Type DataType,
    Func<IWorkflowRegistry,IServiceProvider,WorkflowDefinition> Register);

public sealed record HubTypedActivity(Type StepType, HubActivityRegistration Registration,
    IReadOnlyList<PropertyInfo> Inputs, IReadOnlyList<PropertyInfo> Outputs, PropertyInfo? ResultProperty = null,
    PropertyInfo? ParametersProperty = null, IReadOnlyList<PropertyInfo>? SequentialOutputs = null,
    HubProcessorAffinity? Affinity = null, Func<JsonElement, HubProcessorAffinity?>? ResolveAffinity = null)
{
    internal bool IsExternal { get; init; }

    internal HubProcessorAffinity? Placement(JsonElement input)
    {
        var resolved = ResolveAffinity?.Invoke(input) ?? Affinity;
        resolved?.Validate();
        // A dynamic resolver cannot weaken a static required constraint.
        if (Affinity is { RequiredRegion: not null } fixedAffinity &&
            (resolved is null || resolved.RequiredRegion != fixedAffinity.RequiredRegion ||
             (fixedAffinity.RequiredNodeId is not null && resolved.RequiredNodeId != fixedAffinity.RequiredNodeId)))
            throw new InvalidOperationException("Dynamic affinity cannot relax static placement");
        if (Affinity?.RequiredLabels is { Count: > 0 } requiredLabels &&
            (resolved?.RequiredLabels is null || requiredLabels.Any(pair =>
                !resolved.RequiredLabels.Any(x => x.Key == pair.Key && x.Value == pair.Value))))
            throw new InvalidOperationException("Dynamic affinity cannot relax static required labels");
        return resolved?.HasConstraints == true ? resolved : null;
    }
    internal JsonElement ReadInputs(IStepBody body, HubSnapshotCodec codec) => Read(body, Inputs, codec);
    internal JsonElement ReadOutputs(IStepBody body, HubSnapshotCodec codec) => Read(body, Outputs, codec);
    internal JsonElement ReadSequentialOutputs(IStepBody body, HubSnapshotCodec codec) =>
        Read(body, SequentialOutputs is { Count: > 0 } ? SequentialOutputs : Outputs, codec);
    internal static string PropertyName(PropertyInfo p) => JsonNamingPolicy.CamelCase.ConvertName(p.Name);
    private static JsonElement Read(IStepBody body, IReadOnlyList<PropertyInfo> properties, HubSnapshotCodec codec)
    {
        var values = properties.ToDictionary(PropertyName, property =>
        {
            var value = property.GetValue(body);
            return property.PropertyType == typeof(object) ? codec.EncodeValue(value) : value;
        });
        return JsonSerializer.SerializeToElement(values, HubNativeExecutor.JsonOptions);
    }
    internal static void Apply(IStepBody body,JsonElement payload,IReadOnlyList<PropertyInfo> properties)
    {
        foreach(var property in properties)
        {
            if(!payload.TryGetProperty(PropertyName(property),out var value))
                throw new InvalidOperationException("Missing activity property: "+property.Name);
            property.SetValue(body,property.PropertyType==typeof(object)
                ? HubSnapshotCodec.DecodeUntyped(value)
                : value.Deserialize(property.PropertyType,HubNativeExecutor.JsonOptions));
        }
    }
}

public sealed class HubRuntimeRegistrationBuilder(IServiceCollection services)
{
    public HubRuntimeRegistrationBuilder AddWorkflow<TWorkflow,TData>(string hubId,int partitions=32)
        where TWorkflow : class,IWorkflow<TData> where TData : new()
    {
        services.TryAddTransient<TWorkflow>();
        services.AddSingleton(new HubWorkflowRegistration(hubId,partitions,typeof(TWorkflow),typeof(TData),
            (registry,sp)=>{var workflow=sp.GetRequiredService<TWorkflow>();registry.RegisterWorkflow(workflow);
                return registry.GetDefinition(workflow.Id,workflow.Version);}));
        return this;
    }

    public HubRuntimeRegistrationBuilder AddActivity<TStep>(string hubId,string name,int version,
        Action<HubActivityOptions<TStep>> configure) where TStep : class,IStepBody =>
        RegisterActivity(hubId, name, version, configure, isExternal: false);

    /// <summary>Maps a workflow step to a portable activity executed by another worker.</summary>
    public HubRuntimeRegistrationBuilder AddExternalActivity<TStep>(string hubId, string name, int version,
        Action<HubActivityOptions<TStep>> configure) where TStep : class, IStepBody =>
        RegisterActivity(hubId, name, version, configure, isExternal: true);

    private HubRuntimeRegistrationBuilder RegisterActivity<TStep>(string hubId, string name, int version,
        Action<HubActivityOptions<TStep>> configure, bool isExternal) where TStep : class, IStepBody
    {
        var options=new HubActivityOptions<TStep>();configure(options);
        options.Affinity?.Validate();
        if(string.IsNullOrWhiteSpace(hubId)||hubId.Length>80||string.IsNullOrWhiteSpace(name)||name.Length>80||
           name.StartsWith("__",StringComparison.Ordinal)||version<1||options.Partitions is <1 or >4096)
            throw new ArgumentException("Invalid typed activity registration");
        if(options.Inputs.Distinct().Count()!=options.Inputs.Count || options.Outputs.Distinct().Count()!=options.Outputs.Count ||
           options.SequentialOutputs.Distinct().Count()!=options.SequentialOutputs.Count)
            throw new ArgumentException("Duplicate activity properties");
        if(options.ParametersProperty is not null && options.Inputs.Count!=1)
            throw new ArgumentException("ActivityParameters maps the entire native Activity input to one declared property");
        if (isExternal && (options.ParametersProperty is not null || options.ResultProperty is not null ||
            options.SequentialOutputs.Count > 0))
            throw new ArgumentException("External activities use named typed step inputs and outputs");
        var inputs = options.Inputs.Select(p => new { name = HubTypedActivity.PropertyName(p), type = PortableType(p.PropertyType) }).ToArray();
        var outputs = options.Outputs.Select(p => new { name = HubTypedActivity.PropertyName(p), type = PortableType(p.PropertyType) }).ToArray();
        var contract = isExternal
            ? JsonSerializer.SerializeToElement(new { portableContractVersion = 1, inputs, outputs })
            : JsonSerializer.SerializeToElement(new{
            inputs,
            outputs,
            activityResult=options.ResultProperty?.Name,
            activityParameters=options.ParametersProperty?.Name
        });
        services.TryAddTransient<TStep>();
        services.AddSingleton(new HubTypedActivity(typeof(TStep),new(hubId,name,version,options.Partitions,contract),options.Inputs.ToArray(),options.Outputs.ToArray(),options.ResultProperty,options.ParametersProperty,
            options.SequentialOutputs.ToArray(),options.Affinity,options.ResolveAffinity) { IsExternal = isExternal });
        return this;
    }
    private static string PortableType(Type type)
    {
        type=Nullable.GetUnderlyingType(type)??type;
        if(type==typeof(object) || type==typeof(JsonElement) || type==typeof(JsonDocument))return "json";
        // System.Text.Json writes binary as base64 and these scalars as strings.
        if(type==typeof(byte[]) || type==typeof(Memory<byte>) || type==typeof(ReadOnlyMemory<byte>) ||
           type==typeof(DateOnly) || type==typeof(TimeOnly) || type==typeof(char) || type==typeof(Uri))return "string";
        if(type==typeof(string)||type==typeof(Guid)||type==typeof(DateTime)||type==typeof(DateTimeOffset)||type==typeof(TimeSpan))return "string";
        if(type==typeof(bool))return "boolean";
        if(type.IsEnum||type==typeof(int)||type==typeof(long)||type==typeof(short)||type==typeof(byte)||type==typeof(uint)||type==typeof(ulong)||type==typeof(ushort)||type==typeof(sbyte))return "integer";
        if(type==typeof(double)||type==typeof(float)||type==typeof(decimal))return "number";
        if(type.IsArray||typeof(System.Collections.IEnumerable).IsAssignableFrom(type)&&!typeof(System.Collections.IDictionary).IsAssignableFrom(type))return "array";
        return "object";
    }
}

public static class HubWorkflowRuntimeExtensions
{
    public static HubRuntimeRegistrationBuilder AddHubWorkflowRuntime(this IServiceCollection services,Action<HubRuntimeOptions>? configure=null)
    {
        var options=new HubRuntimeOptions();configure?.Invoke(options);
        options.Topology?.Validate();
        if(options.WorkflowConcurrency is <1 or >256 || options.ActivityConcurrency is <1 or >256 ||
           options.MatchingPartitions is < 1 or > 64)throw new ArgumentException("Invalid Hub worker options");
        services.AddSingleton(options);
        services.AddWorkflow(o=>{
            o.EnableWorkflows=false;o.EnableEvents=false;o.EnableIndexes=false;o.EnablePolling=false;
            o.EnableLifeCycleEventsPublisher=false;o.UseErrorRetryInterval(options.ErrorRetryInterval);
        });
        // Register the native engine services, but no legacy host/background consumers.
        services.RemoveAll<IBackgroundTask>();
        services.RemoveAll<ILifeCycleEventPublisher>();
        services.AddSingleton<HubExecutionSessionAccessor>();
        services.AddSingleton<HubRuntimeStartup>();
        services.AddSingleton<ILifeCycleEventPublisher,HubNativeLifeCyclePublisher>();
        services.AddSingleton(sp=>new HubNativeCatalog(sp.GetServices<HubWorkflowRegistration>(),
            sp.GetServices<HubTypedActivity>(),sp.GetRequiredService<IWorkflowRegistry>(),sp,options));
        services.AddSingleton<HubSnapshotCodec>();
        services.AddTransient<HubNativeExecutor>();
        services.AddTransient<HubWorkflowClient>();
        services.AddWorkflowStepMiddleware<HubActivityMiddleware>();
        services.TryAddSingleton(_=>new HubRestClient(options.HubUrl,options.Token,options.AllowInsecureHttp,
            allowRedirects: false));
        services.AddHostedService<HubRuntimePublisher>();
        if(!options.RegisterOnly)
        {
            services.AddSingleton<HubNativeWorkflowWorker>();
            services.AddSingleton<HubNativeActivityWorker>();
            services.AddHostedService<HubPushProcessor>();
        }
        return new(services);
    }
}

public sealed class HubNativeCatalog
{
    private readonly Dictionary<(string Hub,string Id,int Version),WorkflowDefinition> _definitions=[];
    public IReadOnlyList<HubTypedActivity> Activities { get; }
    internal IReadOnlyList<HubTypedActivity> ExecutableActivities { get; }
    public IReadOnlyList<HubDefinitionRegistration> Definitions { get; }

    internal HubNativeCatalog(IEnumerable<HubWorkflowRegistration> registrations,IEnumerable<HubTypedActivity> activities,
        IWorkflowRegistry registry,IServiceProvider sp,HubRuntimeOptions options)
    {
        Activities=activities.ToArray();
        if(options.SequentialVersionOneCompatibility && Activities.Any(a=>a.Affinity?.HasConstraints == true || a.ResolveAffinity is not null))
            throw new InvalidOperationException("Required processor affinity is not supported by sequential v1 compatibility");
        ExecutableActivities = Activities.Where(activity => !activity.IsExternal).ToArray();
        if(options.SequentialVersionOneCompatibility && ExecutableActivities.GroupBy(a=>(a.Registration.HubId,a.Registration.ActivityType)).Any(g=>g.Count()>1))
            throw new InvalidOperationException("Sequential v1 aliases require one target version per activity name");
        if(Activities.GroupBy(a=>(a.Registration.HubId,a.StepType)).Any(g=>g.Count()>1) ||
           Activities.GroupBy(a=>(a.Registration.HubId,a.Registration.ActivityType,a.Registration.Version)).Any(g=>g.Count()>1))
            throw new InvalidOperationException("Duplicate typed activity identity or routed step type");
        var metadata=new List<HubDefinitionRegistration>();
        foreach(var registration in registrations)
        {
            var definition=registration.Register(registry,sp);
            if(definition.Steps.Any(s=>typeof(WorkflowCore.Primitives.SubWorkflowStepBody).IsAssignableFrom(s.BodyType)))
                throw new NotSupportedException("Upstream SubWorkflowStepBody is unimplemented and cannot be registered");
            _definitions.Add((registration.HubId,definition.Id,definition.Version),definition);
            metadata.Add(new(registration.HubId,definition.Id,definition.Version,registration.Partitions,definition.Steps.Count,
                JsonSerializer.SerializeToElement(new{executionMode="native",protocolVersion=1,
                    steps=definition.Steps.Select(s=>new{stepId=s.Id,name=s.Name,
                        children=s.Children,compensationStepId=s.CompensationStepId,
                        activityType=Activities.SingleOrDefault(a=>a.Registration.HubId==registration.HubId && a.StepType==s.BodyType)?.Registration.ActivityType,
                        kind=Activities.Any(a=>a.Registration.HubId==registration.HubId && a.StepType==s.BodyType)?"Activity":"Native"}).ToArray()})));
        }
        Definitions=metadata;
    }
    internal WorkflowDefinition FindUnique(string id,int version)=>_definitions.Where(x=>x.Key.Id==id&&x.Key.Version==version).Select(x=>x.Value).Single();
    public WorkflowDefinition Find(string hub,string id,int version) => _definitions.GetValueOrDefault((hub,id,version))
        ?? throw new InvalidOperationException("Native workflow version is not registered in this host");
    internal HubTypedActivity? Route(string hub,Type stepType) => Activities.SingleOrDefault(a=>a.Registration.HubId==hub && a.StepType==stepType);
    internal WorkflowStep? Step(string hub,string definition,int version,int stepId) =>
        _definitions.GetValueOrDefault((hub,definition,version))?.Steps.FindById(stepId);
}

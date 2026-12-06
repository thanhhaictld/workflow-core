using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using OpenTelemetry.Logs;
using Npgsql;

internal sealed class BenchmarkObservation : IDisposable
{
    private readonly Meter meter=new("WorkflowCore.FastPath.Benchmark");
    private readonly ActivitySource source=new("WorkflowCore.FastPath.Benchmark");
    private readonly Counter<long> completed, grants, fallback;
    private readonly Histogram<double> latency;
    private readonly MeterProvider? metrics;
    private readonly TracerProvider? traces;
    private readonly ILoggerFactory? logs;
    private readonly ILogger? logger;
    public string RunId {get;}
    public string Scenario {get;}
    public bool Enabled => metrics is not null;
    public BenchmarkObservation()
    {
        RunId=Environment.GetEnvironmentVariable("BENCH_RUN_ID")??Guid.NewGuid().ToString("N");
        Scenario=Environment.GetEnvironmentVariable("BENCH_SCENARIO")??"default";
        completed=meter.CreateCounter<long>("fast_path_completed");
        grants=meter.CreateCounter<long>("fast_path_granted");
        fallback=meter.CreateCounter<long>("fast_path_fallback");
        latency=meter.CreateHistogram<double>("fast_path_latency_ms");
        var endpoint=Environment.GetEnvironmentVariable("BENCH_OBSERVABILITY_ENDPOINT");
        if(string.IsNullOrWhiteSpace(endpoint))return;
        ResourceBuilder Resource()=>ResourceBuilder.CreateDefault().AddService("workflow-fast-path-benchmark",serviceInstanceId:RunId)
            .AddAttributes(new Dictionary<string,object>{{"benchmark.run_id",RunId},{"benchmark.scenario",Scenario}});
        void Export(OtlpExporterOptions o,string signal)
        {
            o.Protocol=OtlpExportProtocol.HttpProtobuf;
            o.Endpoint=new Uri(endpoint.TrimEnd('/')+"/v1/"+signal);
        }
        metrics=Sdk.CreateMeterProviderBuilder().SetResourceBuilder(Resource())
            .AddMeter("WorkflowCore.FastPath.Benchmark","Npgsql")
            .AddRuntimeInstrumentation()
            .AddView("fast_path_latency_ms",new ExplicitBucketHistogramConfiguration{Boundaries=[1,2,5,10,20,30,40,50,75,100,150,250,500,1000,5000]})
            .AddOtlpExporter(o=>Export(o,"metrics"), reader=>reader.PeriodicExportingMetricReaderOptions.ExportIntervalMilliseconds=1000)
            .Build();
        traces=Sdk.CreateTracerProviderBuilder().SetResourceBuilder(Resource())
            .AddSource("WorkflowCore.FastPath.Benchmark","WorkflowCore.Hub","Npgsql")
            .SetSampler(new ParentBasedSampler(new TraceIdRatioBasedSampler(0.01)))
            .AddOtlpExporter(o=>Export(o,"traces")).Build();
        logs=LoggerFactory.Create(b=>b.AddOpenTelemetry(o=>{
            o.SetResourceBuilder(Resource());o.IncludeFormattedMessage=true;
            o.AddOtlpExporter(e=>Export(e,"logs"));
        }));
        logger=logs.CreateLogger("FastPathBenchmark");
    }
    public Activity? Start(string mode,int arm,Guid workflow)
    {
        if(!Enabled)return null;
        var a=source.StartActivity("fast_path.workflow");
        a?.SetTag("benchmark.mode",mode);a?.SetTag("benchmark.arm",arm);
        a?.SetTag("workflow.id",workflow.ToString());return a;
    }
    public void Record(string mode,int arm,double ms,bool granted)
    {
        if(!Enabled)return;
        TagList tags=new(){{"mode",mode},{"arm",arm.ToString()}};
        completed.Add(1,tags);latency.Record(ms,tags);
        if(mode=="direct"){if(granted)grants.Add(1,tags);else fallback.Add(1,tags);}
    }
    public void Log(string message){logger?.LogInformation("{Message}",message);}
    public async Task PersistAsync(string connection,int arm,string mode,int count,int concurrency,DateTime started,string json)
    {
        if(!Enabled)return;
        await using var db=new NpgsqlConnection(connection);
        await db.OpenAsync();
        await using var cmd=new NpgsqlCommand("""
            INSERT INTO fast_path_bench.arm_result(run_id,scenario,arm,mode,workflow_count,concurrency,started_at,result)
              VALUES(@run,@scenario,@arm,@mode,@count,@concurrency,@started,@json::jsonb)
            """,db);
        cmd.Parameters.AddWithValue("run",RunId);cmd.Parameters.AddWithValue("scenario",Scenario);
        cmd.Parameters.AddWithValue("arm",arm);cmd.Parameters.AddWithValue("mode",mode);
        cmd.Parameters.AddWithValue("count",count);cmd.Parameters.AddWithValue("concurrency",concurrency);
        cmd.Parameters.AddWithValue("started",started);cmd.Parameters.AddWithValue("json",json);
        await cmd.ExecuteNonQueryAsync();
        Log("RESULT "+json);
        metrics?.ForceFlush();traces?.ForceFlush();
    }
    public void Dispose(){metrics?.ForceFlush();traces?.ForceFlush();logs?.Dispose();traces?.Dispose();metrics?.Dispose();source.Dispose();meter.Dispose();}
}

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using WorkflowCore.Hub.Telemetry;
using WorkflowCore.Offboarding.Processor;
using WorkflowCore.RemoteExecution;
using WorkflowCore.RemoteExecution.Portable;

// Dedicated DB-free processor for measuring Hub/native workflow throughput.
// Offboarding remains native-only. Optional policy benchmarks register routed
// activities without affecting the original throughput workload.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddWorkflowHubOpenTelemetry("workflow-offboarding-processor", enableProcessCpuSampling: true);

var registerOnly = args.Contains("--register-only", StringComparer.Ordinal);
var registrations = builder.Services.AddHubWorkflowRuntime(options =>
{
    options.RegisterOnly = registerOnly;
    options.WorkflowConcurrency = int.TryParse(
        Environment.GetEnvironmentVariable("WORKFLOW_WORKERS"), out var workers)
        ? workers : 16;
    options.ActivityConcurrency = Environment.GetEnvironmentVariable("POLICY_BENCHMARK_ENABLED") == "true"
        ? int.TryParse(Environment.GetEnvironmentVariable("ACTIVITY_WORKERS"), out var n) ? n : 8
        : 1;
});
// Use policy-only registration for isolated measurements of the policy namespace.
var policyOnly = Environment.GetEnvironmentVariable("POLICY_BENCHMARK_ONLY") == "true";
if (policyOnly && Environment.GetEnvironmentVariable("POLICY_BENCHMARK_ENABLED") != "true")
    throw new InvalidOperationException("POLICY_BENCHMARK_ONLY requires POLICY_BENCHMARK_ENABLED=true");
if (!policyOnly)
    registrations.AddWorkflow<OffboardingWorkflow, OffboardingData>("offboarding", partitions: 64);
if (Environment.GetEnvironmentVariable("POLICY_BENCHMARK_ENABLED") == "true")
{
    registrations
        .AddWorkflow<PolicyUnorderedWorkflow, PolicyBenchmarkData>("policy-benchmark", 8)
        .AddWorkflow<PolicyPartitionWorkflow, PolicyBenchmarkData>("policy-benchmark", 8)
        .AddActivity<PolicyUnorderedStep>("policy-benchmark", "policy-unordered-step", 1, o =>
        {
            o.Partitions = 8;

            o.Input(s => s.ResourceId).Output(s => s.Completed);
        })
        .AddActivity<PolicyPartitionStep>("policy-benchmark", "policy-partition-step", 1, o =>
        {
            o.Partitions = 8;

            o.Input(s => s.ResourceId).Output(s => s.Completed);
        });
}

if (Environment.GetEnvironmentVariable("WFC_DOTNET_PORTABLE_WORKFLOW") == "true")
{
    using var source = typeof(MixedGoWorkflow).Assembly.GetManifestResourceStream("PortableLabDefinition.json")
        ?? throw new InvalidOperationException("Missing portable lab definition");
    var definition = JsonSerializer.Deserialize<PortableDefinition>(source, new JsonSerializerOptions(JsonSerializerDefaults.Web))
        ?? throw new InvalidOperationException("Empty portable lab definition");
    registrations.AddPortableWorkflow("go-experiment", definition, partitions: 4);
}

if (Environment.GetEnvironmentVariable("WFC_GO_MIXED_WORKFLOW") == "true")
{
    registrations
        .AddWorkflow<MixedGoWorkflow, MixedGoData>("go-experiment", partitions: 4)
        .AddExternalActivity<GoDoubleStep>("go-experiment", "workflow-double", 1, activity =>
        {
            activity.Partitions = 4;
            activity.Input(step => step.Value).Input(step => step.FailFirst)
                .Output(step => step.Doubled).Output(step => step.Runtime);
        });
}

await builder.Build().RunAsync();

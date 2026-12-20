using WorkflowCore.Interface;
using WorkflowCore.Models;

namespace WorkflowCore.Offboarding.Processor;

public sealed class MixedGoData
{
    public long Seed { get; set; }
    public bool FailFirst { get; set; }
    public long Prepared { get; set; }
    public long Doubled { get; set; }
    public string Runtime { get; set; } = "";
    public long Final { get; set; }
}

public sealed class MixedGoWorkflow : IWorkflow<MixedGoData>
{
    public string Id => "mixed-double";
    public int Version => 1;

    public void Build(IWorkflowBuilder<MixedGoData> builder) => builder
        .StartWith(context =>
        {
            var data = (MixedGoData)context.Workflow.Data;
            data.Prepared = checked(data.Seed + 1);
            return ExecutionResult.Next();
        }).Name("Prepare in .NET")
        .Then<GoDoubleStep>()
            .Input(step => step.Value, data => data.Prepared)
            .Input(step => step.FailFirst, data => data.FailFirst)
            .Output(data => data.Doubled, step => step.Doubled)
            .Output(data => data.Runtime, step => step.Runtime)
            .OnError(WorkflowErrorHandling.Retry, TimeSpan.FromSeconds(1))
        .Then(context =>
        {
            var data = (MixedGoData)context.Workflow.Data;
            data.Final = checked(data.Doubled + 1);
            return ExecutionResult.Next();
        }).Name("Consume in .NET");
}

public sealed class GoDoubleStep : StepBody
{
    public long Value { get; set; }
    public bool FailFirst { get; set; }
    public long Doubled { get; set; }
    public string Runtime { get; set; } = "";

    public override ExecutionResult Run(IStepExecutionContext context) =>
        throw new InvalidOperationException("The workflow-double activity is executed by the Go worker");
}

public sealed class DotNetIncrementStep : StepBody
{
    public long Value { get; set; }
    public string Runtime { get; set; } = "";

    public override ExecutionResult Run(IStepExecutionContext context)
    {
        Value = checked(Value + 1);
        Runtime = "dotnet";
        return ExecutionResult.Next();
    }
}

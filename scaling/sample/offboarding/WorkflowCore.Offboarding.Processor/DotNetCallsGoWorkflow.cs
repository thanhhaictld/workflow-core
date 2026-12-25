using WorkflowCore.Interface;
using WorkflowCore.Models;

namespace WorkflowCore.Offboarding.Processor;

public sealed class DotNetCallsGoData
{
    public long Value { get; set; }
    public bool FailFirst { get; set; }
    public long Doubled { get; set; }
    public string Runtime { get; set; } = "";
}

public sealed class DotNetCallsGoWorkflow : IWorkflow<DotNetCallsGoData>
{
    public string Id => "dotnet-calls-go";
    public int Version => 1;

    public void Build(IWorkflowBuilder<DotNetCallsGoData> builder) => builder
        .StartWith<GoDoubleStep>()
        .Input(step => step.Value, data => data.Value)
        .Input(step => step.FailFirst, data => data.FailFirst)
        .Output(data => data.Doubled, step => step.Doubled)
        .Output(data => data.Runtime, step => step.Runtime);
}

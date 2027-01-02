# User workflow extensions for Workflow Core

Provides extensions for [Workflow Core](../../../../README.md) to enable human workflows.

## Installing

Install the NuGet package "WorkflowCore.Users"

```
PM> Install-Package WorkflowCore.Users
```

## Usage

Use the .UserStep extension method when building your workflow.
Parameter 2 is a lambda function to resolve the user or group this step will be assigned to.

```C#
public class HumanWorkflow : IWorkflow
{
...
    public void Build(IWorkflowBuilder<object> builder)
    {
        builder
            .StartWith(context => .WriteLine("start"))
                .UserTask("Do you approve", data => "MYDOMAIN\\user")
                    .WithOption("yes", "I approve").Do(then => then
                        .StartWith(context => Console.WriteLine("You approved"))
                    )
                    .WithOption("no", "I do not approve").Do(then => then
                        .StartWith(context => Console.WriteLine("You did not approve"))
                    )
                .Then(context => Console.WriteLine("end"));
    }
  }
```

`UserTask`, its workflow builder extensions and action models remain available
for processor-side authoring. The former `IWorkflowHost` helpers for listing
and publishing actions have been retired with embedded hosting. Distributed
applications use Hub APIs for workflow state and event operations. The Hub
native workflow slice currently supports sequential Activity and Delay steps;
event-driven user tasks require a compatible execution mode.


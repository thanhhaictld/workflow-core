using System;
using WorkflowCore.Interface;
using WorkflowCore.Models;
using Xunit;
using FluentAssertions;
using System.Threading.Tasks;
using WorkflowCore.Testing;

namespace WorkflowCore.IntegrationTests.Scenarios
{
    public class FailingSagaScenario : WorkflowTest<FailingSagaScenario.Workflow, object>
    {
        public class Workflow : IWorkflow<object>
        {
            public static int Event1Fired;
            public static int Event2Fired;
            public static int Event3Fired;
            
            public string Id => "NestedRetrySaga2Workflow";
            public int Version => 1;
            public void Build(IWorkflowBuilder<object> builder)
            {
                builder
                    .StartWith(context => ExecutionResult.Next())
                    .Saga(x => x
                        .StartWith(context => ExecutionResult.Next())
                        .If(data => true)
                            .Do(i => i
                                .StartWith(context =>
                                {
                                    Event1Fired++;
                                    throw new Exception();
                                })
                            )
                        .Then(context => Event2Fired++)
                        )
                        .OnError(WorkflowErrorHandling.Terminate)
                    .Then(context => Event3Fired++);
            }
        }

        public FailingSagaScenario()
        {
            Setup();
            Workflow.Event1Fired = 0;
            Workflow.Event2Fired = 0;
            Workflow.Event3Fired = 0;
        }
                
        [Fact]
        public async Task Scenario()
        {
            var stepErrorReported = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            Host.OnStepError += (workflow, step, exception) => stepErrorReported.TrySetResult(true);

            var workflowId = await StartWorkflowAsync(null);
            var timeout = TimeSpan.FromSeconds(30);
            var status = await WaitForWorkflowToCompleteAsync(workflowId, timeout);

            status.Should().Be(WorkflowStatus.Terminated);
            // In-memory persistence can expose termination before the error callback runs.
            await stepErrorReported.Task.WaitAsync(timeout);
            UnhandledStepErrors.Count.Should().Be(1);
            Workflow.Event1Fired.Should().Be(1);
            Workflow.Event2Fired.Should().Be(0);
            Workflow.Event3Fired.Should().Be(0);
        }
    }
}

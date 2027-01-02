using System;
using System.Linq;
using System.Threading.Tasks;
using FluentAssertions;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using WorkflowCore.Interface;
using WorkflowCore.Models;
using Xunit;

namespace WorkflowCore.AI.Tests
{
    public class SummaryData
    {
        public string Ticket { get; set; }
        public string Summary { get; set; }
    }

    public class SummarizeTicketWorkflow : IWorkflow<SummaryData>
    {
        public string Id => "summarize-ticket";
        public int Version => 1;

        public void Build(IWorkflowBuilder<SummaryData> builder)
        {
            builder
                .StartWith<ChatClientStep>()
                    .Input(step => step.SystemPrompt, data => "Summarize in one sentence.")
                    .Input(step => step.Prompt, data => data.Ticket)
                    .Output(data => data.Summary, step => step.ResponseText);
        }
    }

    public class ChatClientWorkflowScenario
    {
        [Fact]
        public async Task workflow_resolves_chat_client_from_di_and_maps_reply_to_data()
        {
            var client = new FakeChatClient();
            var services = new ServiceCollection()
                .AddLogging()
                .AddWorkflowEngine();
            services.AddSingleton<IChatClient>(client);
            services.AddWorkflowChatClientStep();

            using var provider = services.BuildServiceProvider();
            var registry = provider.GetRequiredService<IWorkflowRegistry>();
            registry.RegisterWorkflow<SummaryData>(new SummarizeTicketWorkflow());
            var definition = registry.GetDefinition("summarize-ticket", 1);
            var pointers = provider.GetRequiredService<IExecutionPointerFactory>();
            var data = new SummaryData { Ticket = "Printer on floor 3 is jammed" };
            var workflow = new WorkflowInstance
            {
                Id = Guid.NewGuid().ToString(),
                WorkflowDefinitionId = definition.Id,
                Version = definition.Version,
                Data = data,
                Status = WorkflowStatus.Runnable,
                ExecutionPointers = new ExecutionPointerCollection(new[] { pointers.BuildGenesisPointer(definition) })
            };

            var result = await provider.GetRequiredService<IWorkflowExecutor>().Execute(workflow);

            result.Errors.Should().BeEmpty();
            workflow.Status.Should().Be(WorkflowStatus.Complete);
            data.Summary.Should().Be("echo: Printer on floor 3 is jammed");
            client.Calls.Should().Be(1);
        }
    }
}

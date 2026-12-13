using System.Threading.Tasks;
using WorkflowCore.Models;
using WorkflowCore.Services;
using Xunit;

namespace WorkflowCore.UnitTests.Services
{
    public class MemoryPersistenceSnapshotTests
    {
        [Fact]
        public async Task WorkflowIdQueryKeepsItsResultsWhileWorkflowsChange()
        {
            var store = new MemoryPersistenceProvider();
            var first = new WorkflowInstance();
            var second = new WorkflowInstance();
            var firstId = await store.CreateNewWorkflow(first);
            var secondId = await store.CreateNewWorkflow(second);
            var workflows = await store.GetWorkflowInstances(new[] { firstId, secondId });

            using var results = workflows.GetEnumerator();
            Assert.True(results.MoveNext());
            Assert.Same(first, results.Current);
            await store.PersistWorkflow(new WorkflowInstance { Id = secondId });
            Assert.True(results.MoveNext());
            Assert.Same(second, results.Current);
            Assert.False(results.MoveNext());
        }
    }
}

using WorkflowCore.Interface;
using WorkflowCore.Models.LifeCycleEvents;

namespace WorkflowCore.Services
{
    internal sealed class NullLifeCycleEventPublisher : ILifeCycleEventPublisher
    {
        public void PublishNotification(LifeCycleEvent evt) { }
    }
}

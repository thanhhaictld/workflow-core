using System;
using WorkflowCore.Models.LifeCycleEvents;

namespace WorkflowCore.Interface
{
    public interface ILifeCycleEventPublisher
    {
        void PublishNotification(LifeCycleEvent evt);
    }
}

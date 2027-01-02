using System.Diagnostics;
using WorkflowCore.Models;

namespace WorkflowCore.Services
{
    internal static class WorkflowActivity
    {
        internal static void Enrich(WorkflowStep workflowStep)
        {
            var activity = Activity.Current;
            if (activity == null)
                return;

            var stepName = string.IsNullOrEmpty(workflowStep.Name)
                ? "inline"
                : workflowStep.Name;
            activity.DisplayName = string.IsNullOrEmpty(activity.DisplayName)
                ? $"step {stepName}"
                : $"{activity.DisplayName} step {stepName}";
            activity.SetTag("workflow.step.id", workflowStep.Id);
            activity.SetTag("workflow.step.name", stepName);
            activity.SetTag("workflow.step.type", workflowStep.BodyType?.Name);
        }
    }
}

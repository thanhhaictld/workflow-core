using WorkflowCore.Interface;
using WorkflowCore.Hub;

public class ReleaseConsumer
{
    public IWorkflowHost? Host { get; set; }
    public HubTaskStore? Store { get; set; }
}

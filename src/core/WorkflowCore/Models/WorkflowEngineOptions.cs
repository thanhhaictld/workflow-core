using System;

namespace WorkflowCore.Models
{
    /// <summary>
    /// Settings used by the Workflow Core registry and executor without selecting
    /// a persistence provider or starting embedded host consumers.
    /// </summary>
    public class WorkflowEngineOptions
    {
        public TimeSpan ErrorRetryInterval { get; private set; } = TimeSpan.FromSeconds(60);

        public void UseErrorRetryInterval(TimeSpan interval)
        {
            if (interval <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(interval));
            ErrorRetryInterval = interval;
        }
    }
}

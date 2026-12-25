namespace WorkflowCore.Hub;

internal static class HubAffinityRollout
{
    // Controls new submissions only. Existing pinned tasks are always enforced.
    internal static bool Enabled =>
        Environment.GetEnvironmentVariable("WFC_HUB_PROCESSOR_AFFINITY_ENABLED") is "true" or "1" or "True";
    internal static bool ExtendedEnabled => Enabled &&
        Environment.GetEnvironmentVariable("WFC_HUB_EXTENDED_AFFINITY_ENABLED") is "true" or "1" or "True";
}

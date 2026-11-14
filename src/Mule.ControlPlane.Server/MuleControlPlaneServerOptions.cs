namespace Mule.ControlPlane.Server;

public sealed class MuleControlPlaneServerOptions
{
    public int CommandBatchSize { get; set; } = 32;
    public TimeSpan CommandLeaseDuration { get; set; } = TimeSpan.FromMinutes(1);
    public TimeSpan CommandPollInterval { get; set; } = TimeSpan.FromSeconds(5);
    public TimeSpan AgentOfflineAfter { get; set; } = TimeSpan.FromMinutes(2);
}

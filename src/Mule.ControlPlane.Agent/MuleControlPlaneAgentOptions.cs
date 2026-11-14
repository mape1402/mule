namespace Mule.ControlPlane.Agent;

public sealed class MuleControlPlaneAgentOptions
{
    public ControlPlaneAgentIdentity Identity { get; set; }
    public string JournalPath { get; set; }
    public int BatchSize { get; set; } = 128;
    public TimeSpan DispatchInterval { get; set; } = TimeSpan.FromSeconds(2);
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan ReconnectDelay { get; set; } = TimeSpan.FromSeconds(5);
}

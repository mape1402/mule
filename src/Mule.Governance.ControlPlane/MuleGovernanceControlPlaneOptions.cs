namespace Mule.Governance.ControlPlane;

public sealed class MuleGovernanceControlPlaneOptions
{
    public TimeSpan SnapshotInterval { get; set; } = TimeSpan.FromSeconds(2);

    public int MaximumRecentEvents { get; set; } = 1_000;
}

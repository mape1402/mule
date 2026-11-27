namespace Mule.Governance;

public sealed class MuleGovernancePolicy
{
    public int MaxConcurrency { get; set; }

    public bool AdaptiveConcurrency { get; set; }

    public int MinimumConcurrency { get; set; } = 1;

    public int InitialConcurrency { get; set; } = 1;

    public int MaximumConcurrency { get; set; } = 32;

    public int IncreaseEverySuccesses { get; set; } = 20;

    public double RequestsPerSecond { get; set; }

    public int BurstCapacity { get; set; } = 1;

    public int CircuitFailureThreshold { get; set; }

    public TimeSpan CircuitBreakDuration { get; set; } = TimeSpan.FromSeconds(30);

    public TimeSpan CapacityRetryDelay { get; set; } = TimeSpan.FromMilliseconds(100);
}

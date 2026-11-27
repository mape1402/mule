namespace Mule;

public sealed class MuleSettings
{
    public const string DefaultLane = "default";

    public MuleRecoveryMode RecoveryMode { get; set; } = MuleRecoveryMode.Polling;

    public TimeSpan DispatchInterval { get; set; } = TimeSpan.FromMinutes(1);

    public bool ImmediateDispatch { get; set; } = true;

    public int DispatchQueueCapacity { get; set; }

    public int ExecutionQueueCapacity { get; set; }

    public int WorkerCount { get; set; } = 1;

    public int MaxDegreeOfParallelism { get; set; } = 1;

    public Func<DurableAction, ExecutionKey?> ExecutionKeySelector { get; set; }

    public int ExecutionKeyCandidateBatchSize { get; set; } = 256;

    public TimeSpan ExecutionKeyContentionDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    public TimeSpan MinimumDeferralDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    public MuleCleanupMode CleanupMode { get; set; } = MuleCleanupMode.Polling;

    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromMinutes(10);

    public TimeSpan CompletedRetention { get; set; } = TimeSpan.FromDays(1);

    public int DispatchBatchSize { get; set; } = 50;

    public int MaxDrainBatchesPerCycle { get; set; } = 1;

    public int MaxDrainActionsPerCycle { get; set; }

    public bool DrainUntilEmpty { get; set; }

    public TimeSpan YieldBetweenDrainBatches { get; set; }

    public int CleanupBatchSize { get; set; } = 500;

    public MuleCleanupSettings Cleanup { get; } = new();

    public int MaxAttempts { get; set; } = 10;

    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(30);

    public MuleRetryPolicy RetryPolicy { get; set; }

    public TimeSpan LockTimeout { get; set; } = TimeSpan.FromMinutes(5);

    public MuleReplaySettings Replay { get; } = new();

    public IDictionary<string, MuleLaneSettings> Lanes { get; } = new Dictionary<string, MuleLaneSettings>(StringComparer.OrdinalIgnoreCase);
}

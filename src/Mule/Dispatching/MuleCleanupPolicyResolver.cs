namespace Mule.Dispatching;

internal static class MuleCleanupPolicyResolver
{
    public static MuleCleanupMode GetMode(MuleSettings settings)
        => settings.Cleanup.IsConfigured
            ? settings.Cleanup.Mode ?? settings.CleanupMode
            : settings.CleanupMode;

    public static MuleResolvedCleanupPolicy Resolve(
        MuleSettings settings,
        MuleCleanupPartition partition)
    {
        var cleanup = settings.Cleanup;
        cleanup.Lanes.TryGetValue(NormalizeLane(partition.Lane), out var lane);

        TimeSpan? retention;
        if (lane != null && lane.Retentions.TryGetValue(partition.Status, out var laneRetention))
        {
            retention = laneRetention;
        }
        else if (cleanup.Retentions.TryGetValue(partition.Status, out var configuredRetention))
        {
            retention = configuredRetention;
        }
        else if (partition.Status == DurableActionStatus.Completed)
        {
            retention = settings.CompletedRetention < TimeSpan.Zero
                ? TimeSpan.FromDays(1)
                : settings.CompletedRetention;
        }
        else
        {
            return null;
        }

        if (retention == null)
            return null;

        return new MuleResolvedCleanupPolicy(
            NormalizeLane(partition.Lane),
            partition.Status,
            retention.Value,
            Positive(lane?.Interval ?? cleanup.Interval ?? settings.CleanupInterval, TimeSpan.FromMinutes(10)),
            Math.Max(1, lane?.BatchSize ?? cleanup.BatchSize ?? settings.CleanupBatchSize),
            Math.Max(1, lane?.MaxBatchesPerCycle ?? cleanup.MaxBatchesPerCycle),
            NonNegative(lane?.YieldBetweenBatches ?? cleanup.YieldBetweenBatches));
    }

    public static TimeSpan GetDefaultInterval(MuleSettings settings)
        => Positive(settings.Cleanup.Interval ?? settings.CleanupInterval, TimeSpan.FromMinutes(10));

    private static TimeSpan Positive(TimeSpan value, TimeSpan fallback)
        => value <= TimeSpan.Zero ? fallback : value;

    private static TimeSpan NonNegative(TimeSpan value)
        => value < TimeSpan.Zero ? TimeSpan.Zero : value;

    private static string NormalizeLane(string lane)
        => string.IsNullOrWhiteSpace(lane) ? MuleSettings.DefaultLane : lane;
}

internal sealed record MuleResolvedCleanupPolicy(
    string Lane,
    DurableActionStatus Status,
    TimeSpan Retention,
    TimeSpan Interval,
    int BatchSize,
    int MaxBatchesPerCycle,
    TimeSpan YieldBetweenBatches);

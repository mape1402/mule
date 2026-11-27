namespace Mule;

public sealed class MuleCleanupSettings
{
    private readonly Dictionary<DurableActionStatus, TimeSpan?> _retentions = new();
    private readonly Dictionary<string, MuleLaneCleanupSettings> _lanes = new(StringComparer.OrdinalIgnoreCase);

    public bool IsConfigured { get; internal set; }

    public MuleCleanupMode? Mode { get; internal set; }

    public TimeSpan? Interval { get; internal set; }

    public int? BatchSize { get; internal set; }

    public int MaxBatchesPerCycle { get; internal set; } = 1;

    public TimeSpan YieldBetweenBatches { get; internal set; }

    public IReadOnlyDictionary<DurableActionStatus, TimeSpan?> Retentions => _retentions;

    public IReadOnlyDictionary<string, MuleLaneCleanupSettings> Lanes => _lanes;

    internal void SetRetention(DurableActionStatus status, TimeSpan? retention)
        => _retentions[status] = retention;

    internal MuleLaneCleanupSettings GetOrAddLane(string lane)
    {
        if (!_lanes.TryGetValue(lane, out var settings))
        {
            settings = new MuleLaneCleanupSettings();
            _lanes[lane] = settings;
        }

        return settings;
    }
}

public sealed class MuleLaneCleanupSettings
{
    private readonly Dictionary<DurableActionStatus, TimeSpan?> _retentions = new();

    public TimeSpan? Interval { get; internal set; }

    public int? BatchSize { get; internal set; }

    public int? MaxBatchesPerCycle { get; internal set; }

    public TimeSpan? YieldBetweenBatches { get; internal set; }

    public IReadOnlyDictionary<DurableActionStatus, TimeSpan?> Retentions => _retentions;

    internal void SetRetention(DurableActionStatus status, TimeSpan? retention)
        => _retentions[status] = retention;
}

namespace Mule.Configuration;

internal sealed class MuleCleanupBuilder : IMuleCleanupBuilder
{
    private readonly MuleCleanupSettings _settings;

    public MuleCleanupBuilder(MuleCleanupSettings settings)
        => _settings = settings ?? throw new ArgumentNullException(nameof(settings));

    public IMuleCleanupBuilder Disabled() => UseMode(MuleCleanupMode.Disabled);

    public IMuleCleanupBuilder Polling() => UseMode(MuleCleanupMode.Polling);

    public IMuleCleanupBuilder Scheduled() => UseMode(MuleCleanupMode.Scheduled);

    public IMuleCleanupBuilder Every(TimeSpan interval)
    {
        MuleCleanupConfiguration.ValidateInterval(interval, nameof(interval));
        _settings.Interval = interval;
        return this;
    }

    public IMuleCleanupBuilder WithBatchSize(int batchSize)
    {
        MuleCleanupConfiguration.ValidatePositive(batchSize, nameof(batchSize));
        _settings.BatchSize = batchSize;
        return this;
    }

    public IMuleCleanupBuilder WithMaxBatchesPerCycle(int maxBatches)
    {
        MuleCleanupConfiguration.ValidatePositive(maxBatches, nameof(maxBatches));
        _settings.MaxBatchesPerCycle = maxBatches;
        return this;
    }

    public IMuleCleanupBuilder YieldBetweenBatches(TimeSpan delay)
    {
        MuleCleanupConfiguration.ValidateDelay(delay, nameof(delay));
        _settings.YieldBetweenBatches = delay;
        return this;
    }

    public IMuleCleanupBuilder Retain(DurableActionStatus status, TimeSpan retention)
    {
        MuleCleanupConfiguration.ValidateRule(status, retention);
        _settings.SetRetention(status, retention);
        return this;
    }

    public IMuleCleanupBuilder KeepForever(DurableActionStatus status)
    {
        MuleCleanupConfiguration.ValidateTerminalStatus(status);
        _settings.SetRetention(status, null);
        return this;
    }

    public IMuleCleanupBuilder ForLane(string lane, Action<IMuleLaneCleanupBuilder> configure)
    {
        if (string.IsNullOrWhiteSpace(lane))
            throw new ArgumentException("A lane name is required.", nameof(lane));
        if (configure == null)
            throw new ArgumentNullException(nameof(configure));

        var normalizedLane = lane.Trim();
        configure(new MuleLaneCleanupBuilder(_settings.GetOrAddLane(normalizedLane)));
        return this;
    }

    private IMuleCleanupBuilder UseMode(MuleCleanupMode mode)
    {
        _settings.Mode = mode;
        return this;
    }
}

internal sealed class MuleLaneCleanupBuilder : IMuleLaneCleanupBuilder
{
    private readonly MuleLaneCleanupSettings _settings;

    public MuleLaneCleanupBuilder(MuleLaneCleanupSettings settings)
        => _settings = settings ?? throw new ArgumentNullException(nameof(settings));

    public IMuleLaneCleanupBuilder Every(TimeSpan interval)
    {
        MuleCleanupConfiguration.ValidateInterval(interval, nameof(interval));
        _settings.Interval = interval;
        return this;
    }

    public IMuleLaneCleanupBuilder WithBatchSize(int batchSize)
    {
        MuleCleanupConfiguration.ValidatePositive(batchSize, nameof(batchSize));
        _settings.BatchSize = batchSize;
        return this;
    }

    public IMuleLaneCleanupBuilder WithMaxBatchesPerCycle(int maxBatches)
    {
        MuleCleanupConfiguration.ValidatePositive(maxBatches, nameof(maxBatches));
        _settings.MaxBatchesPerCycle = maxBatches;
        return this;
    }

    public IMuleLaneCleanupBuilder YieldBetweenBatches(TimeSpan delay)
    {
        MuleCleanupConfiguration.ValidateDelay(delay, nameof(delay));
        _settings.YieldBetweenBatches = delay;
        return this;
    }

    public IMuleLaneCleanupBuilder Retain(DurableActionStatus status, TimeSpan retention)
    {
        MuleCleanupConfiguration.ValidateRule(status, retention);
        _settings.SetRetention(status, retention);
        return this;
    }

    public IMuleLaneCleanupBuilder KeepForever(DurableActionStatus status)
    {
        MuleCleanupConfiguration.ValidateTerminalStatus(status);
        _settings.SetRetention(status, null);
        return this;
    }
}

internal static class MuleCleanupConfiguration
{
    public static void ValidateRule(DurableActionStatus status, TimeSpan retention)
    {
        ValidateTerminalStatus(status);
        ValidateDelay(retention, nameof(retention));
    }

    public static void ValidateTerminalStatus(DurableActionStatus status)
    {
        if (status is not DurableActionStatus.Completed and not DurableActionStatus.Failed and not DurableActionStatus.Cancelled)
            throw new ArgumentOutOfRangeException(nameof(status), status, "Cleanup can only target terminal action statuses.");
    }

    public static void ValidateInterval(TimeSpan value, string parameterName)
    {
        if (value <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(parameterName, "Cleanup intervals must be greater than zero.");
    }

    public static void ValidateDelay(TimeSpan value, string parameterName)
    {
        if (value < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(parameterName, "Cleanup durations cannot be negative.");
    }

    public static void ValidatePositive(int value, string parameterName)
    {
        if (value <= 0)
            throw new ArgumentOutOfRangeException(parameterName, "Cleanup limits must be greater than zero.");
    }
}

namespace Mule.Scheduling;

using Cronos;

internal static class MuleCronSchedule
{
    public static DateTimeOffset? GetNext(MuleTaskName name, MuleTaskScheduleOptions options, DateTimeOffset fromUtc)
    {
        Validate(options);
        var format = options.CronFormat == MuleCronFormat.IncludeSeconds ? CronFormat.IncludeSeconds : CronFormat.Standard;
        var expression = CronExpression.Parse(options.Cron, format);
        var timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);
        var start = options.StartsOnUtc is { } starts && starts > fromUtc ? starts : fromUtc;
        var next = expression.GetNextOccurrence(start, timeZone, inclusive: false);
        if (next == null) return null;
        if (options.EndsOnUtc is { } ends && next.Value > ends) return null;
        if (options.MaxJitter <= TimeSpan.Zero) return next;
        var jitter = DeterministicJitter(name, next.Value, options.MaxJitter);
        var jittered = next.Value.Add(jitter);
        return options.EndsOnUtc is { } maximum && jittered > maximum ? maximum : jittered;
    }

    public static void Validate(MuleTaskScheduleOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.Cron)) throw new ArgumentException("Cron is required.", nameof(options));
        if (string.IsNullOrWhiteSpace(options.TimeZone)) throw new ArgumentException("Time zone is required.", nameof(options));
        if (string.IsNullOrWhiteSpace(options.Lane)) throw new ArgumentException("Lane is required.", nameof(options));
        if (options.RequestVersion <= 0) throw new ArgumentOutOfRangeException(nameof(options), "Request version must be positive.");
        if (options.MaxCatchUpOccurrences <= 0) throw new ArgumentOutOfRangeException(nameof(options), "Max catch-up occurrences must be positive.");
        if (options.MaxMisfireLookback < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(options), "Misfire lookback cannot be negative.");
        if (options.MaxJitter < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(options), "Jitter cannot be negative.");
        if (options.MaxOccurrences <= 0) throw new ArgumentOutOfRangeException(nameof(options), "Max occurrences must be positive when provided.");
        if (options.EndsOnUtc is { } ends && options.StartsOnUtc is { } starts && ends < starts)
            throw new ArgumentException("Schedule end must be on or after its start.", nameof(options));
        _ = CronExpression.Parse(options.Cron, options.CronFormat == MuleCronFormat.IncludeSeconds ? CronFormat.IncludeSeconds : CronFormat.Standard);
        _ = TimeZoneInfo.FindSystemTimeZoneById(options.TimeZone);
    }

    private static TimeSpan DeterministicJitter(MuleTaskName name, DateTimeOffset occurrence, TimeSpan maximum)
    {
        ulong hash = 14695981039346656037;
        foreach (var character in $"{name.Value}:{occurrence.UtcTicks}")
        {
            hash ^= character;
            hash *= 1099511628211;
        }
        return TimeSpan.FromTicks((long)(hash % (ulong)(maximum.Ticks + 1)));
    }
}

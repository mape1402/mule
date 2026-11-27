namespace Mule.Scheduling;

public sealed class MuleTaskEnqueueOptions
{
    public DateTimeOffset? ExecuteOnUtc { get; set; }

    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public string CorrelationId { get; set; }

    public int RequestVersion { get; set; } = 1;

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }

    public IDictionary<string, string> Metadata { get; } = new Dictionary<string, string>(StringComparer.Ordinal);
}

public sealed class MuleTaskScheduleOptions
{
    public bool Enabled { get; set; } = true;

    public string Cron { get; set; }

    public MuleCronFormat CronFormat { get; set; }

    public string TimeZone { get; set; } = "UTC";

    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public MuleMisfirePolicy Misfire { get; set; } = MuleMisfirePolicy.RunOnce;

    public MuleOverlapPolicy Overlap { get; set; } = MuleOverlapPolicy.Queue;

    public int MaxCatchUpOccurrences { get; set; } = 100;

    public TimeSpan MaxMisfireLookback { get; set; } = TimeSpan.FromDays(7);

    public TimeSpan MaxJitter { get; set; }

    public DateTimeOffset? StartsOnUtc { get; set; }

    public DateTimeOffset? EndsOnUtc { get; set; }

    public int? MaxOccurrences { get; set; }

    public int RequestVersion { get; set; } = 1;

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }
}

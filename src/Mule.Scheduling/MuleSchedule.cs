namespace Mule.Scheduling;

public sealed class MuleSchedule
{
    public Ulid Id { get; set; } = Ulid.NewUlid();

    public Ulid ConcurrencyToken { get; set; } = Ulid.NewUlid();

    public MuleTaskName Name { get; set; }

    public MuleTaskKey TaskKey { get; set; }

    public string Request { get; set; }

    public int RequestVersion { get; set; } = 1;

    public string Cron { get; set; }

    public MuleCronFormat CronFormat { get; set; }

    public string TimeZone { get; set; } = "UTC";

    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }

    public MuleMisfirePolicy Misfire { get; set; } = MuleMisfirePolicy.RunOnce;

    public MuleOverlapPolicy Overlap { get; set; } = MuleOverlapPolicy.Queue;

    public int MaxCatchUpOccurrences { get; set; } = 100;

    public TimeSpan MaxMisfireLookback { get; set; } = TimeSpan.FromDays(7);

    public TimeSpan MaxJitter { get; set; }

    public DateTimeOffset? StartsOnUtc { get; set; }

    public DateTimeOffset? EndsOnUtc { get; set; }

    public int? MaxOccurrences { get; set; }

    public int Occurrences { get; set; }

    public MuleScheduleStatus Status { get; set; } = MuleScheduleStatus.Active;

    public MuleScheduleSource Source { get; set; }

    public long Revision { get; set; } = 1;

    public DateTimeOffset? NextOccurrenceOnUtc { get; set; }

    public string ClaimOwner { get; set; }

    public Ulid? ClaimToken { get; set; }

    public DateTimeOffset? ClaimExpiresOnUtc { get; set; }

    public DateTimeOffset CreatedOnUtc { get; set; }

    public DateTimeOffset UpdatedOnUtc { get; set; }
}

public enum MuleScheduleSource
{
    Attribute = 0,
    Registration = 1,
    Runtime = 2
}

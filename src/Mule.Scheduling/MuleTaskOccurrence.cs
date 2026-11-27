namespace Mule.Scheduling;

public sealed class MuleTaskOccurrence
{
    public Ulid Id { get; set; } = Ulid.NewUlid();

    public Ulid ConcurrencyToken { get; set; } = Ulid.NewUlid();

    public Ulid? ScheduleId { get; set; }

    public long ScheduleRevision { get; set; }

    public MuleTaskName Name { get; set; }

    public MuleTaskKey TaskKey { get; set; }

    public string Request { get; set; }

    public int RequestVersion { get; set; } = 1;

    public MuleTaskOccurrenceSource Source { get; set; }

    public MuleTaskOccurrenceStatus Status { get; set; } = MuleTaskOccurrenceStatus.Pending;

    public DateTimeOffset ScheduledOnUtc { get; set; }

    public DateTimeOffset NotBeforeUtc { get; set; }

    public string Lane { get; set; } = MuleSettings.DefaultLane;

    public TenantKey? Tenant { get; set; }

    public ResourceKey? Resource { get; set; }

    public MuleOverlapPolicy Overlap { get; set; } = MuleOverlapPolicy.Allow;

    public string CorrelationId { get; set; }

    public string Metadata { get; set; }

    public Ulid? ActionId { get; set; }

    public string ClaimOwner { get; set; }

    public Ulid? ClaimToken { get; set; }

    public DateTimeOffset? ClaimExpiresOnUtc { get; set; }

    public int MaterializationAttempts { get; set; }

    public string LastError { get; set; }

    public DateTimeOffset CreatedOnUtc { get; set; }

    public DateTimeOffset UpdatedOnUtc { get; set; }

    public DateTimeOffset? CompletedOnUtc { get; set; }
}

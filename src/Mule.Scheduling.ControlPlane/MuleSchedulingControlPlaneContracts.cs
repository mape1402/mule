namespace Mule.Scheduling.ControlPlane;

public static class MuleSchedulingControlPlaneContracts
{
    public const string Capability = "mule.scheduling.v1";

    public static readonly ContractType ScheduleChanged = ContractType.From("mule.scheduling.schedule.changed.v1");
    public static readonly ContractType ScheduleDeleted = ContractType.From("mule.scheduling.schedule.deleted.v1");
    public static readonly ContractType OccurrenceChanged = ContractType.From("mule.scheduling.occurrence.changed.v1");
    public static readonly ContractType PauseSchedule = ContractType.From("mule.scheduling.schedule.pause.v1");
    public static readonly ContractType ResumeSchedule = ContractType.From("mule.scheduling.schedule.resume.v1");
    public static readonly ContractType TriggerSchedule = ContractType.From("mule.scheduling.schedule.trigger.v1");
    public static readonly ContractType DeleteSchedule = ContractType.From("mule.scheduling.schedule.delete.v1");
}

public sealed record MuleSchedulingSchedulePayload(
    string Id,
    string Name,
    string TaskKey,
    string Cron,
    MuleCronFormat CronFormat,
    string TimeZone,
    string Lane,
    MuleMisfirePolicy Misfire,
    MuleOverlapPolicy Overlap,
    MuleScheduleStatus Status,
    long Revision,
    int Occurrences,
    DateTimeOffset? NextOccurrenceOnUtc,
    DateTimeOffset CreatedOnUtc,
    DateTimeOffset UpdatedOnUtc);

public sealed record MuleSchedulingOccurrencePayload(
    string Id,
    string ScheduleId,
    string Name,
    string TaskKey,
    MuleTaskOccurrenceSource Source,
    MuleTaskOccurrenceStatus Status,
    DateTimeOffset ScheduledOnUtc,
    DateTimeOffset NotBeforeUtc,
    string Lane,
    string CorrelationId,
    string ActionId,
    int MaterializationAttempts,
    string LastError,
    DateTimeOffset CreatedOnUtc,
    DateTimeOffset UpdatedOnUtc,
    DateTimeOffset? CompletedOnUtc);

public sealed record MuleSchedulingScheduleCommand(string Name);

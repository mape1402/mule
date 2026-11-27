namespace Mule.Scheduling.ControlPlane;

public sealed record MuleSchedulingScheduleSummary(
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    MuleSchedulingSchedulePayload Schedule);

public sealed record MuleSchedulingOccurrenceSummary(
    ServiceId ServiceId,
    EnvironmentId Environment,
    InstanceId InstanceId,
    MuleSchedulingOccurrencePayload Occurrence);

public sealed record MuleSchedulingDashboardSnapshot(
    int ActiveSchedules,
    int PausedSchedules,
    int PendingOccurrences,
    int RunningOccurrences,
    int FailedOccurrences,
    int CompletedOccurrences);

public interface IMuleSchedulingControlPlaneQueryService
{
    ValueTask<IReadOnlyCollection<MuleSchedulingScheduleSummary>> GetSchedulesAsync(
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        string search = null,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleSchedulingOccurrenceSummary>> GetOccurrencesAsync(
        DateTimeOffset sinceUtc,
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        string search = null,
        CancellationToken cancellationToken = default);

    ValueTask<MuleSchedulingDashboardSnapshot> GetDashboardAsync(
        DateTimeOffset sinceUtc,
        ServiceId? serviceId = null,
        EnvironmentId? environment = null,
        CancellationToken cancellationToken = default);
}

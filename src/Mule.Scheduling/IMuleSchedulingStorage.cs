namespace Mule.Scheduling;

public interface IMuleSchedulingStorage
{
    ValueTask<MuleSchedule> UpsertScheduleAsync(MuleSchedule schedule, CancellationToken cancellationToken = default);

    ValueTask<MuleTaskOccurrence> AddOccurrenceAsync(MuleTaskOccurrence occurrence, CancellationToken cancellationToken = default);

    ValueTask<MuleSchedule> FindScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<MuleTaskOccurrence> FindOccurrenceAsync(Ulid occurrenceId, CancellationToken cancellationToken = default);

    ValueTask<MuleSchedule> UpdateScheduleStateAsync(
        MuleTaskName name,
        MuleScheduleStatus status,
        DateTimeOffset? nextOccurrenceOnUtc,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask<bool> DeleteScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleSchedule>> ClaimDueSchedulesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default);

    ValueTask<DateTimeOffset?> GetNextScheduleOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default);

    ValueTask<DateTimeOffset?> GetNextOccurrenceOnUtcAsync(DateTimeOffset now, CancellationToken cancellationToken = default);

    ValueTask<bool> AdvanceScheduleAsync(
        Ulid scheduleId,
        Ulid claimToken,
        DateTimeOffset? nextOccurrenceOnUtc,
        int generatedOccurrences,
        MuleScheduleStatus status,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask<IReadOnlyCollection<MuleTaskOccurrence>> ClaimPendingOccurrencesAsync(
        DateTimeOffset now,
        string owner,
        int batchSize,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken = default);

    ValueTask<bool> MarkOccurrenceEnqueuedAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask<bool> ReleaseOccurrenceAsync(
        Ulid occurrenceId,
        Ulid claimToken,
        DateTimeOffset notBeforeUtc,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask MarkOccurrenceRunningAsync(
        Ulid occurrenceId,
        Ulid actionId,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask MarkOccurrenceRetryingAsync(
        Ulid occurrenceId,
        Ulid actionId,
        string error,
        DateTimeOffset now,
        CancellationToken cancellationToken = default);

    ValueTask MarkOccurrenceCompletedAsync(Ulid occurrenceId, DateTimeOffset now, CancellationToken cancellationToken = default);

    ValueTask MarkOccurrenceFailedAsync(Ulid occurrenceId, string error, DateTimeOffset now, CancellationToken cancellationToken = default);

    ValueTask<bool> HasActiveOccurrenceAsync(Ulid scheduleId, CancellationToken cancellationToken = default);

    ValueTask<int> CleanOccurrencesAsync(DateTimeOffset olderThanUtc, int batchSize, CancellationToken cancellationToken = default);
}

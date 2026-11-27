namespace Mule.Scheduling.Testing;

public interface IMuleSchedulingTestHarness
{
    MuleSchedulingManualTimeProvider Time { get; }

    Task<MuleSchedulingRunResult> RunDueAsync(CancellationToken cancellationToken = default);

    Task<MuleSchedulingRunResult> AdvanceAsync(TimeSpan amount, CancellationToken cancellationToken = default);

    ValueTask<MuleSchedule> FindScheduleAsync(MuleTaskName name, CancellationToken cancellationToken = default);

    ValueTask<MuleTaskOccurrence> FindOccurrenceAsync(Ulid occurrenceId, CancellationToken cancellationToken = default);

    Task<MuleTaskOccurrence> WaitForOccurrenceAsync(
        Ulid occurrenceId,
        MuleTaskOccurrenceStatus status,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default);
}

public readonly record struct MuleSchedulingRunResult(int GeneratedOccurrences, int MaterializedActions);

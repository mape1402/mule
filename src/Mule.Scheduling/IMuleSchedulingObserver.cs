namespace Mule.Scheduling;

public interface IMuleSchedulingObserver
{
    ValueTask OnEventAsync(MuleSchedulingEvent schedulingEvent, CancellationToken cancellationToken = default);
}

public sealed record MuleSchedulingEvent(
    MuleSchedulingEventKind Kind,
    DateTimeOffset OccurredOnUtc,
    MuleSchedule Schedule = null,
    MuleTaskOccurrence Occurrence = null,
    MuleTaskName? ScheduleName = null);

public enum MuleSchedulingEventKind
{
    ScheduleChanged = 0,
    OccurrenceChanged = 1,
    ScheduleDeleted = 2
}

internal static class MuleSchedulingObservers
{
    public static async ValueTask NotifyAsync(
        IReadOnlyCollection<IMuleSchedulingObserver> observers,
        MuleSchedulingEvent schedulingEvent,
        CancellationToken cancellationToken)
    {
        foreach (var observer in observers)
            await observer.OnEventAsync(schedulingEvent, cancellationToken);
    }
}

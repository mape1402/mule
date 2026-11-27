namespace Mule.Scheduling;

internal sealed class MuleScheduleManager : IMuleScheduleManager
{
    private readonly IMuleSchedulingStorage _storage;
    private readonly MuleSchedulingSignal _signal;
    private readonly TimeProvider _timeProvider;
    private readonly IReadOnlyCollection<IMuleSchedulingObserver> _observers;

    public MuleScheduleManager(
        IMuleSchedulingStorage storage,
        MuleSchedulingSignal signal,
        TimeProvider timeProvider,
        IEnumerable<IMuleSchedulingObserver> observers = null)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _observers = observers?.ToArray() ?? Array.Empty<IMuleSchedulingObserver>();
    }

    public ValueTask<MuleSchedule> PauseAsync(MuleTaskName name, CancellationToken cancellationToken = default)
        => ChangeStateAsync(name, MuleScheduleStatus.Paused, null, cancellationToken);

    public async ValueTask<MuleSchedule> ResumeAsync(MuleTaskName name, CancellationToken cancellationToken = default)
    {
        var schedule = await RequireScheduleAsync(name, cancellationToken);
        var next = MuleCronSchedule.GetNext(name, ToOptions(schedule), _timeProvider.GetUtcNow());
        if (next == null) throw new InvalidOperationException($"Schedule '{name}' has no future occurrence.");
        return await ChangeStateAsync(name, MuleScheduleStatus.Active, next, cancellationToken);
    }

    public async ValueTask<MuleTaskReceipt> TriggerAsync(MuleTaskName name, CancellationToken cancellationToken = default)
    {
        var schedule = await RequireScheduleAsync(name, cancellationToken);
        var now = _timeProvider.GetUtcNow();
        var occurrence = await _storage.AddOccurrenceAsync(new MuleTaskOccurrence
        {
            ScheduleId = schedule.Id,
            ScheduleRevision = schedule.Revision,
            Name = MuleTaskName.From($"{name.Value}:manual:{Ulid.NewUlid()}"),
            TaskKey = schedule.TaskKey,
            Request = schedule.Request,
            RequestVersion = schedule.RequestVersion,
            Source = MuleTaskOccurrenceSource.Manual,
            ScheduledOnUtc = now,
            NotBeforeUtc = now,
            Lane = schedule.Lane,
            Tenant = schedule.Tenant,
            Resource = schedule.Resource,
            Overlap = schedule.Overlap,
            CreatedOnUtc = now,
            UpdatedOnUtc = now
        }, cancellationToken);
        await NotifyOccurrenceAsync(occurrence, cancellationToken);
        _signal.Signal();
        return new(occurrence.Id, occurrence.ActionId, occurrence.Name);
    }

    public async ValueTask<bool> DeleteAsync(MuleTaskName name, CancellationToken cancellationToken = default)
    {
        var deleted = await _storage.DeleteScheduleAsync(name, cancellationToken);
        if (deleted)
        {
            await MuleSchedulingObservers.NotifyAsync(
                _observers,
                new(MuleSchedulingEventKind.ScheduleDeleted, _timeProvider.GetUtcNow(), ScheduleName: name),
                cancellationToken);
            _signal.Signal();
        }
        return deleted;
    }

    private async ValueTask<MuleSchedule> ChangeStateAsync(
        MuleTaskName name,
        MuleScheduleStatus status,
        DateTimeOffset? next,
        CancellationToken cancellationToken)
    {
        var schedule = await _storage.UpdateScheduleStateAsync(
            name, status, next, _timeProvider.GetUtcNow(), cancellationToken);
        await MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.ScheduleChanged, _timeProvider.GetUtcNow(), Schedule: schedule),
            cancellationToken);
        _signal.Signal();
        return schedule;
    }

    private async ValueTask<MuleSchedule> RequireScheduleAsync(MuleTaskName name, CancellationToken cancellationToken)
        => await _storage.FindScheduleAsync(name, cancellationToken)
            ?? throw new InvalidOperationException($"Schedule '{name}' was not found.");

    private ValueTask NotifyOccurrenceAsync(MuleTaskOccurrence occurrence, CancellationToken cancellationToken)
        => MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.OccurrenceChanged, _timeProvider.GetUtcNow(), Occurrence: occurrence),
            cancellationToken);

    private static MuleTaskScheduleOptions ToOptions(MuleSchedule schedule) => new()
    {
        Cron = schedule.Cron,
        CronFormat = schedule.CronFormat,
        TimeZone = schedule.TimeZone,
        Lane = schedule.Lane,
        Tenant = schedule.Tenant,
        Resource = schedule.Resource,
        MaxCatchUpOccurrences = schedule.MaxCatchUpOccurrences,
        MaxMisfireLookback = schedule.MaxMisfireLookback,
        MaxJitter = schedule.MaxJitter,
        StartsOnUtc = schedule.StartsOnUtc,
        EndsOnUtc = schedule.EndsOnUtc,
        MaxOccurrences = schedule.MaxOccurrences,
        RequestVersion = schedule.RequestVersion
    };
}

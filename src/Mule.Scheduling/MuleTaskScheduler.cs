namespace Mule.Scheduling;

using System.Text.Json;

internal sealed class MuleTaskScheduler : IMuleTaskScheduler
{
    private static readonly JsonSerializerOptions MetadataJson = new(JsonSerializerDefaults.Web);
    private readonly IMuleSchedulingStorage _storage;
    private readonly MuleTaskRegistry _registry;
    private readonly IMuleSerializer _serializer;
    private readonly MuleSchedulingSignal _signal;
    private readonly TimeProvider _timeProvider;
    private readonly IReadOnlyCollection<IMuleSchedulingObserver> _observers;
    private readonly IReadOnlyCollection<IMuleTaskOptionsFilter> _optionsFilters;

    public MuleTaskScheduler(
        IMuleSchedulingStorage storage,
        MuleTaskRegistry registry,
        IMuleSerializer serializer,
        MuleSchedulingSignal signal,
        TimeProvider timeProvider,
        IEnumerable<IMuleSchedulingObserver> observers = null,
        IEnumerable<IMuleTaskOptionsFilter> optionsFilters = null)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _registry = registry ?? throw new ArgumentNullException(nameof(registry));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _observers = observers is null
            ? Array.Empty<IMuleSchedulingObserver>()
            : observers.ToArray();
        _optionsFilters = optionsFilters?.ToArray() ?? Array.Empty<IMuleTaskOptionsFilter>();
    }

    public ValueTask<MuleTaskReceipt> EnqueueAsync<TTask>(
        MuleTaskName name,
        MuleTaskEnqueueOptions options,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask
        => EnqueueCoreAsync(typeof(TTask), TTask.Key, name, null, options, cancellationToken);

    public ValueTask<MuleTaskReceipt> EnqueueAsync<TTask>(
        MuleTaskName name,
        Action<MuleTaskEnqueueOptions> configure,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask
        => EnqueueAsync<TTask>(name, Build(configure), cancellationToken);

    public ValueTask<MuleTaskReceipt> EnqueueAsync<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        MuleTaskEnqueueOptions options,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
    {
        ArgumentNullException.ThrowIfNull(request);
        return EnqueueCoreAsync(typeof(TTask), TTask.Key, name, _serializer.Serialize(request), options, cancellationToken);
    }

    public ValueTask<MuleTaskReceipt> EnqueueAsync<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        Action<MuleTaskEnqueueOptions> configure,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
        => EnqueueAsync<TTask, TRequest>(name, request, Build(configure), cancellationToken);

    public ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask>(
        MuleTaskName name,
        MuleTaskScheduleOptions options,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask
        => ScheduleCoreAsync(typeof(TTask), TTask.Key, name, null, options, MuleScheduleSource.Runtime, cancellationToken);

    public ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask>(
        MuleTaskName name,
        Action<MuleTaskScheduleOptions> configure,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask
        => ScheduleAsync<TTask>(name, Build(configure), cancellationToken);

    public ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        MuleTaskScheduleOptions options,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
    {
        ArgumentNullException.ThrowIfNull(request);
        return ScheduleCoreAsync(typeof(TTask), TTask.Key, name, _serializer.Serialize(request), options, MuleScheduleSource.Runtime, cancellationToken);
    }

    public ValueTask<MuleScheduleReceipt> ScheduleAsync<TTask, TRequest>(
        MuleTaskName name,
        TRequest request,
        Action<MuleTaskScheduleOptions> configure,
        CancellationToken cancellationToken = default)
        where TTask : class, IMuleTask<TRequest>
        where TRequest : notnull
        => ScheduleAsync<TTask, TRequest>(name, request, Build(configure), cancellationToken);

    internal async ValueTask<MuleScheduleReceipt> ScheduleCoreAsync(
        Type taskType,
        MuleTaskKey taskKey,
        MuleTaskName name,
        string request,
        MuleTaskScheduleOptions options,
        MuleScheduleSource source,
        CancellationToken cancellationToken)
    {
        ValidateTask(taskType, taskKey);
        ArgumentNullException.ThrowIfNull(options);
        foreach (var filter in _optionsFilters)
            await filter.ApplyAsync(new MuleTaskScheduleFilterContext(taskKey, name, options), cancellationToken);
        MuleCronSchedule.Validate(options);
        var now = _timeProvider.GetUtcNow();
        var existing = await _storage.FindScheduleAsync(name, cancellationToken);
        var occurrences = existing?.Occurrences ?? 0;
        var status = options.Enabled ? MuleScheduleStatus.Active : MuleScheduleStatus.Disabled;
        var next = status == MuleScheduleStatus.Active ? MuleCronSchedule.GetNext(name, options, now) : null;
        if (status == MuleScheduleStatus.Active
            && (next == null || options.MaxOccurrences is { } maximum && occurrences >= maximum))
            status = MuleScheduleStatus.Completed;

        var schedule = await _storage.UpsertScheduleAsync(new MuleSchedule
        {
            Name = name,
            TaskKey = taskKey,
            Request = request,
            RequestVersion = options.RequestVersion,
            Cron = options.Cron,
            CronFormat = options.CronFormat,
            TimeZone = options.TimeZone,
            Lane = options.Lane,
            Tenant = options.Tenant,
            Resource = options.Resource,
            Misfire = options.Misfire,
            Overlap = options.Overlap,
            MaxCatchUpOccurrences = options.MaxCatchUpOccurrences,
            MaxMisfireLookback = options.MaxMisfireLookback,
            MaxJitter = options.MaxJitter,
            StartsOnUtc = options.StartsOnUtc,
            EndsOnUtc = options.EndsOnUtc,
            MaxOccurrences = options.MaxOccurrences,
            Status = status,
            Source = source,
            NextOccurrenceOnUtc = status == MuleScheduleStatus.Active ? next : null,
            CreatedOnUtc = existing?.CreatedOnUtc ?? now,
            UpdatedOnUtc = now
        }, cancellationToken);
        await MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.ScheduleChanged, now, Schedule: schedule),
            cancellationToken);
        _signal.Signal();
        return new(schedule.Id, schedule.Name, schedule.Revision);
    }

    private async ValueTask<MuleTaskReceipt> EnqueueCoreAsync(
        Type taskType,
        MuleTaskKey taskKey,
        MuleTaskName name,
        string request,
        MuleTaskEnqueueOptions options,
        CancellationToken cancellationToken)
    {
        ValidateTask(taskType, taskKey);
        ArgumentNullException.ThrowIfNull(options);
        foreach (var filter in _optionsFilters)
            await filter.ApplyAsync(new MuleTaskEnqueueFilterContext(taskKey, name, options), cancellationToken);
        Validate(options);
        var now = _timeProvider.GetUtcNow();
        var scheduledOnUtc = options.ExecuteOnUtc is { } executeOn && executeOn > now ? executeOn : now;
        var occurrence = await _storage.AddOccurrenceAsync(new MuleTaskOccurrence
        {
            Name = name,
            TaskKey = taskKey,
            Request = request,
            RequestVersion = options.RequestVersion,
            Source = MuleTaskOccurrenceSource.Enqueue,
            Status = MuleTaskOccurrenceStatus.Pending,
            ScheduledOnUtc = scheduledOnUtc,
            NotBeforeUtc = scheduledOnUtc,
            Lane = options.Lane,
            Tenant = options.Tenant,
            Resource = options.Resource,
            CorrelationId = options.CorrelationId,
            Metadata = options.Metadata.Count == 0 ? null : JsonSerializer.Serialize(options.Metadata, MetadataJson),
            CreatedOnUtc = now,
            UpdatedOnUtc = now
        }, cancellationToken);
        await MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.OccurrenceChanged, now, Occurrence: occurrence),
            cancellationToken);
        _signal.Signal();
        return new(occurrence.Id, occurrence.ActionId, occurrence.Name);
    }

    private void ValidateTask(Type taskType, MuleTaskKey taskKey)
    {
        var descriptor = _registry.Get(taskType);
        if (descriptor.Key != taskKey)
            throw new InvalidOperationException($"Task type '{taskType.FullName}' is registered with key '{descriptor.Key}', not '{taskKey}'.");
    }

    private static MuleTaskEnqueueOptions Build(Action<MuleTaskEnqueueOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new MuleTaskEnqueueOptions();
        configure(options);
        return options;
    }

    private static MuleTaskScheduleOptions Build(Action<MuleTaskScheduleOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new MuleTaskScheduleOptions();
        configure(options);
        return options;
    }

    private static void Validate(MuleTaskEnqueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.Lane)) throw new ArgumentException("Lane is required.", nameof(options));
        if (options.RequestVersion <= 0) throw new ArgumentOutOfRangeException(nameof(options), "Request version must be positive.");
    }
}

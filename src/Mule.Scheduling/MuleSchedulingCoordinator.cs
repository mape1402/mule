namespace Mule.Scheduling;

using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

internal sealed class MuleSchedulingCoordinator
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly MuleSchedulingSettings _settings;
    private readonly TimeProvider _timeProvider;
    private readonly IReadOnlyCollection<IMuleSchedulingObserver> _observers;

    public MuleSchedulingCoordinator(
        IServiceScopeFactory scopeFactory,
        IOptions<MuleSchedulingSettings> settings,
        TimeProvider timeProvider,
        IEnumerable<IMuleSchedulingObserver> observers = null)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _settings = settings?.Value ?? throw new ArgumentNullException(nameof(settings));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _observers = observers is null
            ? Array.Empty<IMuleSchedulingObserver>()
            : observers.ToArray();
    }

    public async Task RegisterDefaultsAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var services = scope.ServiceProvider;
        var registry = services.GetRequiredService<MuleTaskRegistry>();
        var serializer = services.GetRequiredService<IMuleSerializer>();
        var scheduler = (MuleTaskScheduler)services.GetRequiredService<IMuleTaskScheduler>();

        foreach (var registration in registry.DefaultSchedules)
        {
            var options = new MuleTaskScheduleOptions();
            registration.Configure(services, options);
            var request = registration.RequestFactory?.Invoke(services);
            await scheduler.ScheduleCoreAsync(
                registration.Descriptor.TaskType,
                registration.Descriptor.Key,
                registration.Name,
                request == null ? null : serializer.Serialize(request),
                options,
                registration.Source,
                cancellationToken);
        }
    }

    public async Task<int> GenerateDueOccurrencesAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var now = _timeProvider.GetUtcNow();
        var schedules = await storage.ClaimDueSchedulesAsync(
            now,
            _settings.InstanceId,
            Math.Max(1, _settings.ScheduleBatchSize),
            GetLockTimeout(),
            cancellationToken);
        var generated = 0;

        foreach (var schedule in schedules)
            generated += await GenerateAsync(storage, schedule, now, cancellationToken);

        return generated;
    }

    public async Task<int> MaterializePendingOccurrencesAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var services = scope.ServiceProvider;
        var storage = services.GetRequiredService<IMuleSchedulingStorage>();
        var client = services.GetRequiredService<IMuleClient>();
        var now = _timeProvider.GetUtcNow();
        var occurrences = await storage.ClaimPendingOccurrencesAsync(
            now,
            _settings.InstanceId,
            Math.Max(1, _settings.OccurrenceBatchSize),
            GetLockTimeout(),
            cancellationToken);
        if (occurrences.Count == 0) return 0;

        try
        {
            var intents = occurrences.Select(CreateIntent).ToArray();
            var actionIds = await client.EnqueueManyAsync(intents, cancellationToken);
            var index = 0;
            foreach (var occurrence in occurrences)
            {
                await storage.MarkOccurrenceEnqueuedAsync(
                    occurrence.Id,
                    occurrence.ClaimToken!.Value,
                    actionIds.ElementAt(index++),
                    _timeProvider.GetUtcNow(),
                    cancellationToken);
                var updated = await storage.FindOccurrenceAsync(occurrence.Id, cancellationToken);
                if (updated != null) await NotifyOccurrenceAsync(updated, cancellationToken);
            }
            return occurrences.Count;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            await ReleaseAfterFailureAsync(storage, occurrences, exception, cancellationToken);
            throw;
        }
    }

    private async Task ReleaseAfterFailureAsync(
        IMuleSchedulingStorage storage,
        IReadOnlyCollection<MuleTaskOccurrence> occurrences,
        Exception exception,
        CancellationToken cancellationToken)
    {
        foreach (var occurrence in occurrences)
        {
            await storage.ReleaseOccurrenceAsync(
                occurrence.Id,
                occurrence.ClaimToken!.Value,
                _timeProvider.GetUtcNow().Add(GetRetryDelay()),
                exception.ToString(),
                _timeProvider.GetUtcNow(),
                cancellationToken);
        }
    }

    public async Task<int> CleanupAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        return await storage.CleanOccurrencesAsync(
            _timeProvider.GetUtcNow().Subtract(GetRetention()),
            Math.Max(1, _settings.CleanupBatchSize),
            cancellationToken);
    }

    public async Task<DateTimeOffset?> GetNextDueOnUtcAsync(CancellationToken cancellationToken)
    {
        using var scope = _scopeFactory.CreateScope();
        var storage = scope.ServiceProvider.GetRequiredService<IMuleSchedulingStorage>();
        var now = _timeProvider.GetUtcNow();
        var schedule = await storage.GetNextScheduleOnUtcAsync(now, cancellationToken);
        var occurrence = await storage.GetNextOccurrenceOnUtcAsync(now, cancellationToken);
        return new[] { schedule, occurrence }.Where(x => x != null).OrderBy(x => x).FirstOrDefault();
    }

    private async Task<int> GenerateAsync(
        IMuleSchedulingStorage storage,
        MuleSchedule schedule,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        var due = schedule.NextOccurrenceOnUtc;
        if (due == null || schedule.ClaimToken == null) return 0;
        var options = ToOptions(schedule);
        var occurrenceTimes = SelectOccurrenceTimes(schedule, options, due.Value, now);
        if (schedule.MaxOccurrences is { } maximum)
            occurrenceTimes = occurrenceTimes.Take(Math.Max(0, maximum - schedule.Occurrences)).ToList();
        var generated = 0;

        foreach (var scheduledOnUtc in occurrenceTimes)
        {
            var terminalStatus = MuleTaskOccurrenceStatus.Pending;
            if (schedule.Overlap == MuleOverlapPolicy.Skip
                && await storage.HasActiveOccurrenceAsync(schedule.Id, cancellationToken))
                terminalStatus = MuleTaskOccurrenceStatus.Skipped;

            var occurrence = await storage.AddOccurrenceAsync(new MuleTaskOccurrence
            {
                ScheduleId = schedule.Id,
                ScheduleRevision = schedule.Revision,
                Name = OccurrenceName(schedule, scheduledOnUtc),
                TaskKey = schedule.TaskKey,
                Request = schedule.Request,
                RequestVersion = schedule.RequestVersion,
                Source = scheduledOnUtc < now ? MuleTaskOccurrenceSource.Misfire : MuleTaskOccurrenceSource.Schedule,
                Status = terminalStatus,
                ScheduledOnUtc = scheduledOnUtc,
                NotBeforeUtc = scheduledOnUtc,
                Lane = schedule.Lane,
                Tenant = schedule.Tenant,
                Resource = schedule.Resource,
                Overlap = schedule.Overlap,
                CreatedOnUtc = now,
                UpdatedOnUtc = now,
                CompletedOnUtc = terminalStatus == MuleTaskOccurrenceStatus.Skipped ? now : null
            }, cancellationToken);
            await NotifyOccurrenceAsync(occurrence, cancellationToken);
            generated++;
        }

        var nextFrom = schedule.Misfire == MuleMisfirePolicy.CatchUp && occurrenceTimes.Count > 0
            ? occurrenceTimes[^1]
            : now;
        var next = MuleCronSchedule.GetNext(schedule.Name, options, nextFrom);
        var total = schedule.Occurrences + generated;
        var status = next == null || schedule.MaxOccurrences is { } limit && total >= limit
            ? MuleScheduleStatus.Completed
            : MuleScheduleStatus.Active;
        if (schedule.MaxOccurrences is { } max && schedule.Occurrences + generated >= max)
            status = MuleScheduleStatus.Completed;

        await storage.AdvanceScheduleAsync(
            schedule.Id,
            schedule.ClaimToken.Value,
            status == MuleScheduleStatus.Active ? next : null,
            generated,
            status,
            now,
            cancellationToken);
        schedule.NextOccurrenceOnUtc = status == MuleScheduleStatus.Active ? next : null;
        schedule.Occurrences += generated;
        schedule.Status = status;
        schedule.UpdatedOnUtc = now;
        await MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.ScheduleChanged, now, Schedule: schedule),
            cancellationToken);
        return generated;
    }

    private static List<DateTimeOffset> SelectOccurrenceTimes(
        MuleSchedule schedule,
        MuleTaskScheduleOptions options,
        DateTimeOffset due,
        DateTimeOffset now)
    {
        if (schedule.Misfire == MuleMisfirePolicy.Skip && due < now)
            return [];
        if (schedule.Misfire != MuleMisfirePolicy.CatchUp || due >= now)
            return [due];

        var minimum = now.Subtract(schedule.MaxMisfireLookback);
        var times = new List<DateTimeOffset>();
        var cursor = due;
        if (cursor < minimum)
        {
            var bounded = MuleCronSchedule.GetNext(schedule.Name, options, minimum.AddTicks(-1));
            if (bounded == null) return times;
            cursor = bounded.Value;
        }
        while (cursor <= now && times.Count < schedule.MaxCatchUpOccurrences)
        {
            if (cursor >= minimum) times.Add(cursor);
            var next = MuleCronSchedule.GetNext(schedule.Name, options, cursor);
            if (next == null) break;
            cursor = next.Value;
        }
        return times;
    }

    private static MuleTaskName OccurrenceName(MuleSchedule schedule, DateTimeOffset scheduledOnUtc)
        => MuleTaskName.From($"{schedule.Name.Value}:{scheduledOnUtc.UtcTicks}");

    private static MuleTaskScheduleOptions ToOptions(MuleSchedule schedule) => new()
    {
        Cron = schedule.Cron,
        CronFormat = schedule.CronFormat,
        TimeZone = schedule.TimeZone,
        Lane = schedule.Lane,
        Tenant = schedule.Tenant,
        Resource = schedule.Resource,
        Misfire = schedule.Misfire,
        Overlap = schedule.Overlap,
        MaxCatchUpOccurrences = schedule.MaxCatchUpOccurrences,
        MaxMisfireLookback = schedule.MaxMisfireLookback,
        MaxJitter = schedule.MaxJitter,
        StartsOnUtc = schedule.StartsOnUtc,
        EndsOnUtc = schedule.EndsOnUtc,
        MaxOccurrences = schedule.MaxOccurrences,
        RequestVersion = schedule.RequestVersion
    };

    private static MuleIntent CreateIntent(MuleTaskOccurrence occurrence)
        => MuleIntent.For(
            MuleScheduledTaskAction.Key,
            new MuleScheduledTaskInvocation(
                occurrence.Id,
                occurrence.Name.Value,
                occurrence.TaskKey.Value,
                occurrence.Request,
                occurrence.ScheduledOnUtc),
            options =>
            {
                options.Lane = occurrence.Lane;
                options.Tenant = occurrence.Tenant;
                options.Resource = occurrence.Resource;
                options.CorrelationId = occurrence.CorrelationId;
                options.DeduplicationKey = occurrence.Id.ToString();
                if (string.IsNullOrWhiteSpace(occurrence.Metadata)) return;
                var metadata = JsonSerializer.Deserialize<Dictionary<string, string>>(occurrence.Metadata);
                foreach (var item in metadata ?? []) options.Metadata[item.Key] = item.Value;
            });

    private TimeSpan GetLockTimeout()
        => _settings.LockTimeout > TimeSpan.Zero ? _settings.LockTimeout : TimeSpan.FromMinutes(2);

    private TimeSpan GetRetryDelay()
        => _settings.MaterializationRetryDelay > TimeSpan.Zero
            ? _settings.MaterializationRetryDelay
            : TimeSpan.FromSeconds(5);

    private TimeSpan GetRetention()
        => _settings.CompletedOccurrenceRetention > TimeSpan.Zero
            ? _settings.CompletedOccurrenceRetention
            : TimeSpan.FromDays(30);

    private ValueTask NotifyOccurrenceAsync(MuleTaskOccurrence occurrence, CancellationToken cancellationToken)
        => MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.OccurrenceChanged, _timeProvider.GetUtcNow(), Occurrence: occurrence),
            cancellationToken);
}

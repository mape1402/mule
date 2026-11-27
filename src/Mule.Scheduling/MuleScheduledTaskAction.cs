namespace Mule.Scheduling;

using Microsoft.Extensions.Options;

internal sealed record MuleScheduledTaskInvocation(
    Ulid OccurrenceId,
    string Name,
    string TaskKey,
    string Request,
    DateTimeOffset ScheduledOnUtc);

internal sealed class MuleScheduledTaskAction : IMuleAction<MuleScheduledTaskInvocation>
{
    public static readonly ActionKey Key = ActionKey.From("mule.scheduling.execute.v1");

    private readonly IMuleSchedulingStorage _storage;
    private readonly MuleTaskRegistry _registry;
    private readonly MuleSettings _settings;
    private readonly TimeProvider _timeProvider;
    private readonly IReadOnlyCollection<IMuleSchedulingObserver> _observers;

    public MuleScheduledTaskAction(
        IMuleSchedulingStorage storage,
        MuleTaskRegistry registry,
        IOptions<MuleSettings> settings,
        TimeProvider timeProvider,
        IEnumerable<IMuleSchedulingObserver> observers = null)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _registry = registry ?? throw new ArgumentNullException(nameof(registry));
        _settings = settings?.Value ?? throw new ArgumentNullException(nameof(settings));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _observers = observers?.ToArray() ?? Array.Empty<IMuleSchedulingObserver>();
    }

    public async ValueTask ExecuteAsync(
        MuleActionContext<MuleScheduledTaskInvocation> context,
        CancellationToken cancellationToken)
    {
        var invocation = context.Payload;
        var taskName = MuleTaskName.From(invocation.Name);
        var taskKey = MuleTaskKey.From(invocation.TaskKey);
        var now = _timeProvider.GetUtcNow();
        await _storage.MarkOccurrenceRunningAsync(invocation.OccurrenceId, context.Id, now, cancellationToken);
        await NotifyAsync(invocation.OccurrenceId, cancellationToken);

        try
        {
            var descriptor = _registry.Get(taskKey);
            await descriptor.ExecuteAsync(new(
                invocation.OccurrenceId,
                taskName,
                taskKey,
                invocation.Request,
                invocation.ScheduledOnUtc,
                context.Id), context.Services, cancellationToken);
            await _storage.MarkOccurrenceCompletedAsync(
                invocation.OccurrenceId,
                _timeProvider.GetUtcNow(),
                cancellationToken);
            await NotifyAsync(invocation.OccurrenceId, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            now = _timeProvider.GetUtcNow();
            if (context.Action.Attempts + 1 >= GetMaximumAttempts(context.Lane))
            {
                await _storage.MarkOccurrenceFailedAsync(
                    invocation.OccurrenceId,
                    exception.ToString(),
                    now,
                    cancellationToken);
            }
            else
            {
                await _storage.MarkOccurrenceRetryingAsync(
                    invocation.OccurrenceId,
                    context.Id,
                    exception.ToString(),
                    now,
                    cancellationToken);
            }
            await NotifyAsync(invocation.OccurrenceId, cancellationToken);
            throw;
        }
    }

    private int GetMaximumAttempts(string lane)
    {
        _settings.Lanes.TryGetValue(lane, out var laneSettings);
        var configured = laneSettings?.RetryPolicy?.MaxAttempts
            ?? _settings.RetryPolicy?.MaxAttempts
            ?? (laneSettings?.MaxAttempts > 0 ? laneSettings.MaxAttempts : _settings.MaxAttempts);
        return Math.Max(1, configured);
    }

    private async ValueTask NotifyAsync(Ulid occurrenceId, CancellationToken cancellationToken)
    {
        var occurrence = await _storage.FindOccurrenceAsync(occurrenceId, cancellationToken);
        if (occurrence == null) return;
        await MuleSchedulingObservers.NotifyAsync(
            _observers,
            new(MuleSchedulingEventKind.OccurrenceChanged, _timeProvider.GetUtcNow(), Occurrence: occurrence),
            cancellationToken);
    }
}

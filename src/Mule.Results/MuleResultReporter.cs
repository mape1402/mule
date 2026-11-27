namespace Mule.Results;

using Microsoft.Extensions.Options;
using Mule.Lifecycle;

internal sealed class MuleResultReporter : IMuleResultReporter
{
    private readonly IMuleSerializer _serializer;
    private readonly IMuleResultsStorage _storage;
    private readonly IMuleLifecycleObserver _lifecycle;
    private readonly MuleResultContextAccessor _context;
    private readonly MuleResultsOptions _options;
    private readonly TimeProvider _timeProvider;

    public MuleResultReporter(
        IMuleSerializer serializer,
        IMuleResultsStorage storage,
        IMuleLifecycleObserver lifecycle,
        MuleResultContextAccessor context,
        IOptions<MuleResultsOptions> options,
        TimeProvider timeProvider)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _lifecycle = lifecycle ?? throw new ArgumentNullException(nameof(lifecycle));
        _context = context ?? throw new ArgumentNullException(nameof(context));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask<MuleActionProgress> ReportProgressAsync<TProgress>(
        MuleActionContext context,
        TProgress progress,
        Action<MuleProgressOptions> configure = null,
        CancellationToken cancellationToken = default)
    {
        Validate(context, progress);
        var options = new MuleProgressOptions();
        configure?.Invoke(options);
        if (options.Percent is < 0 or > 100)
            throw new ArgumentOutOfRangeException(nameof(configure), "Progress percent must be between 0 and 100.");
        if (options.Version <= 0)
            throw new ArgumentOutOfRangeException(nameof(configure), "Progress version must be positive.");
        var payload = _serializer.Serialize(progress);
        var now = _timeProvider.GetUtcNow();
        var stored = await _storage.AddProgressAsync(new MuleActionProgress
        {
            ActionId = context.Id,
            Percent = options.Percent,
            Message = options.Message,
            ProgressType = typeof(TProgress).AssemblyQualifiedName,
            ProgressVersion = options.Version,
            Payload = payload,
            OccurredOnUtc = now
        }, cancellationToken);
        await _lifecycle.OnEventAsync(new MuleLifecycleEvent
        {
            Kind = MuleLifecycleEventKind.ActionProgress,
            ActionId = context.Id,
            ActionKey = context.Key,
            Lane = context.Lane,
            CorrelationId = context.CorrelationId,
            OccurredOnUtc = now,
            Metadata = context.Metadata,
            Payload = new MuleActionProgressEvent(
                stored.Id,
                stored.Sequence,
                stored.Percent,
                stored.Message,
                stored.ProgressType,
                stored.ProgressVersion,
                LifecyclePayload(stored.Payload))
        }, cancellationToken);
        return stored;
    }

    public ValueTask SetResultAsync<TResult>(
        MuleActionContext context,
        TResult result,
        Action<MuleResultOptions> configure = null,
        CancellationToken cancellationToken = default)
    {
        Validate(context, result);
        cancellationToken.ThrowIfCancellationRequested();
        var options = new MuleResultOptions();
        configure?.Invoke(options);
        if (options.Version <= 0)
            throw new ArgumentOutOfRangeException(nameof(configure), "Result version must be positive.");
        var now = _timeProvider.GetUtcNow();
        _context.Current.PendingResult = new MuleActionResult
        {
            ActionId = context.Id,
            ResultType = typeof(TResult).AssemblyQualifiedName,
            ResultVersion = options.Version,
            Payload = _serializer.Serialize(result),
            CreatedOnUtc = now,
            UpdatedOnUtc = now
        };
        return ValueTask.CompletedTask;
    }

    private void Validate<T>(MuleActionContext context, T value)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(value);
        var current = _context.Current;
        if (current == null || current.Action.Id != context.Id)
            throw new InvalidOperationException("Results and progress can only be reported by the action currently executing.");
    }

    private string LifecyclePayload(string payload)
        => _options.IncludePayloadInLifecycleEvents
            && payload.Length <= Math.Max(0, _options.MaximumLifecyclePayloadLength)
                ? payload
                : null;
}

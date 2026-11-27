namespace Mule.Results;

using Microsoft.Extensions.Options;
using Mule.Execution;
using Mule.Lifecycle;

internal sealed class MuleResultsExecutionFilter : IMuleExecutionFilter
{
    private readonly MuleResultContextAccessor _context;
    private readonly IMuleResultsStorage _storage;
    private readonly IMuleLifecycleObserver _lifecycle;
    private readonly MuleResultsOptions _options;

    public MuleResultsExecutionFilter(
        MuleResultContextAccessor context,
        IMuleResultsStorage storage,
        IMuleLifecycleObserver lifecycle,
        IOptions<MuleResultsOptions> options)
    {
        _context = context ?? throw new ArgumentNullException(nameof(context));
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _lifecycle = lifecycle ?? throw new ArgumentNullException(nameof(lifecycle));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public async ValueTask ExecuteAsync(
        MuleExecutionFilterContext context,
        MuleExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        using (_context.Begin(context.Action))
        {
            await next(cancellationToken);
            var result = _context.Current.PendingResult;
            if (result == null || context.IsDeferred) return;
            var stored = await _storage.UpsertResultAsync(result, cancellationToken);
            await _lifecycle.OnEventAsync(new MuleLifecycleEvent
            {
                Kind = MuleLifecycleEventKind.ActionResult,
                ActionId = context.Action.Id,
                ActionKey = context.Action.Key,
                Lane = context.Action.Lane,
                CorrelationId = context.Action.CorrelationId,
                OccurredOnUtc = stored.UpdatedOnUtc,
                Metadata = new MuleActionContext(context.Action, context.Services).Metadata,
                Payload = new MuleActionResultEvent(
                    stored.ResultType,
                    stored.ResultVersion,
                    LifecyclePayload(stored.Payload))
            }, cancellationToken);
        }
    }

    private string LifecyclePayload(string payload)
        => _options.IncludePayloadInLifecycleEvents
            && payload.Length <= Math.Max(0, _options.MaximumLifecyclePayloadLength)
                ? payload
                : null;
}

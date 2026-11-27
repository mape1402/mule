namespace Mule.Cancellation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Mule.Lifecycle;
using Mule.Dispatching;

internal sealed class MuleCancellationService : IMuleCancellationService
{
    private readonly IServiceProvider _services;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MuleCancellationService> _logger;
    private readonly IMuleLifecycleObserver _lifecycle;
    private readonly MuleSchedulerSignal _schedulerSignal;

    public MuleCancellationService(
        IServiceProvider services,
        TimeProvider timeProvider,
        ILogger<MuleCancellationService> logger,
        IMuleLifecycleObserver lifecycle = null,
        MuleSchedulerSignal schedulerSignal = null)
    {
        _services = services ?? throw new ArgumentNullException(nameof(services));
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _lifecycle = lifecycle ?? new NullMuleLifecycleObserver();
        _schedulerSignal = schedulerSignal;
    }

    public async ValueTask<MuleCancellationResult> CancelAsync(
        Ulid actionId,
        CancellationToken cancellationToken = default)
    {
        if (actionId == Ulid.Empty)
            throw new ArgumentException("An action ID is required.", nameof(actionId));

        var storage = _services.GetService<IMuleCancellationStorage>();
        if (storage == null)
            return new MuleCancellationResult(actionId, MuleCancellationOutcome.NotSupported);

        var result = await storage.CancelAsync(actionId, _timeProvider.GetUtcNow(), cancellationToken);
        LogResult(result);
        if (result.Outcome == MuleCancellationOutcome.Cancelled)
        {
            _schedulerSignal?.SignalCleanup();
            await _lifecycle.OnEventAsync(new MuleLifecycleEvent
            {
                Kind = MuleLifecycleEventKind.ActionCancelled,
                ActionId = actionId,
                OccurredOnUtc = result.CancelledOnUtc ?? _timeProvider.GetUtcNow()
            }, cancellationToken);
        }
        return result;
    }

    private void LogResult(MuleCancellationResult result)
    {
        if (result.Outcome == MuleCancellationOutcome.Cancelled)
        {
            _logger.LogInformation("Mule action {MuleActionId} was cancelled.", result.ActionId);
            return;
        }

        if (result.Outcome == MuleCancellationOutcome.AlreadyCancelled)
        {
            _logger.LogInformation("Mule action {MuleActionId} was already cancelled.", result.ActionId);
            return;
        }

        _logger.LogWarning(
            "Mule action {MuleActionId} could not be cancelled with outcome {MuleCancellationOutcome}.",
            result.ActionId,
            result.Outcome);
    }
}

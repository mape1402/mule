namespace Mule.Governance;

using Mule.Execution;

internal sealed class MuleGovernanceExecutionFilter : IMuleExecutionFilter
{
    private static readonly DeferralReason GovernanceDeferral = DeferralReason.From("governance");
    private readonly MuleGovernanceCoordinator _coordinator;
    private readonly IReadOnlyCollection<IMuleGovernanceObserver> _observers;
    private readonly TimeProvider _timeProvider;

    public MuleGovernanceExecutionFilter(
        MuleGovernanceCoordinator coordinator,
        IEnumerable<IMuleGovernanceObserver> observers,
        TimeProvider timeProvider)
    {
        _coordinator = coordinator ?? throw new ArgumentNullException(nameof(coordinator));
        _observers = observers?.ToArray() ?? Array.Empty<IMuleGovernanceObserver>();
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    public async ValueTask ExecuteAsync(
        MuleExecutionFilterContext context,
        MuleExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        var now = _timeProvider.GetUtcNow();
        if (context.Action.DeadlineOnUtc is { } deadline && deadline <= now)
            throw new MuleDeadlineExceededException(context.Action.Id, deadline);

        var admission = _coordinator.TryAcquire(context.Action);
        if (!admission.Accepted)
        {
            var retryOnUtc = admission.RetryOnUtc;
            context.DeferUntil(retryOnUtc, GovernanceDeferral);
            foreach (var observer in _observers)
            {
                await observer.OnThrottledAsync(
                    context.Action,
                    MuleGovernancePolicyKey.Parse(admission.PolicyKey),
                    admission.Reason,
                    retryOnUtc,
                    cancellationToken);
            }
            return;
        }

        try
        {
            await next(cancellationToken);
            admission.Lease.Report(true, _timeProvider.GetUtcNow());
        }
        catch
        {
            var completedOnUtc = _timeProvider.GetUtcNow();
            var opened = admission.Lease.Report(false, completedOnUtc);
            foreach (var (key, openUntilUtc) in opened)
            {
                foreach (var observer in _observers)
                    await observer.OnCircuitOpenedAsync(
                        context.Action,
                        MuleGovernancePolicyKey.Parse(key),
                        openUntilUtc,
                        cancellationToken);
            }
            throw;
        }
        finally
        {
            admission.Lease.Dispose();
        }
    }
}

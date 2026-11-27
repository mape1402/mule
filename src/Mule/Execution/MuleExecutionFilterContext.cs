namespace Mule.Execution;

public sealed class MuleExecutionFilterContext
{
    private MuleActionDeferral _deferral;

    public MuleExecutionFilterContext(DurableAction action, IServiceProvider services)
    {
        Action = action ?? throw new ArgumentNullException(nameof(action));
        Services = services ?? throw new ArgumentNullException(nameof(services));
    }

    public DurableAction Action { get; }

    public IServiceProvider Services { get; }

    public bool IsDeferred => _deferral != null;

    public DateTimeOffset? DeferredUntilUtc => _deferral?.NotBeforeUtc;

    public DeferralReason? DeferralReason => _deferral?.Reason;

    public void DeferUntil(DateTimeOffset notBeforeUtc, DeferralReason reason)
    {
        if (notBeforeUtc == default)
            throw new ArgumentException("A valid deferral date is required.", nameof(notBeforeUtc));
        if (string.IsNullOrWhiteSpace(reason.Value))
            throw new ArgumentException("A deferral reason is required.", nameof(reason));

        _deferral = new MuleActionDeferral(notBeforeUtc, reason);
    }

    internal MuleActionDeferral GetDeferral() => _deferral;
}

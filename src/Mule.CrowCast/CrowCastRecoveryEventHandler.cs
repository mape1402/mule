namespace Mule.CrowCast;

using global::CrowCast.Events;
using global::CrowCast.Membership;
using Mule.Dispatching;

internal sealed class CrowCastRecoveryEventHandler : ICrowCastEventHandler<CrowCastMemberChanged>
{
    private readonly IMulePendingWorkActivator _activator;

    public CrowCastRecoveryEventHandler(IMulePendingWorkActivator activator)
    {
        _activator = activator ?? throw new ArgumentNullException(nameof(activator));
    }

    public ValueTask HandleAsync(CrowCastMemberChanged @event, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (@event.Current.Status is CrowCastMemberStatus.Dead or CrowCastMemberStatus.Left)
            _activator.SignalRecovery();
        return ValueTask.CompletedTask;
    }
}

namespace Mule.CrowCast;

using global::CrowCast;
using global::CrowCast.Events;
using global::CrowCast.Membership;
using Mule.Dispatching;

internal sealed class CrowCastRecoveryEventHandler :
    ICrowCastEventHandler<CrowCastMemberChanged>,
    ICrowCastEventHandler<CrowCastCoordinatorChanged>
{
    private readonly ICrowCast _crowCast;
    private readonly IMulePendingWorkActivator _activator;

    public CrowCastRecoveryEventHandler(ICrowCast crowCast, IMulePendingWorkActivator activator)
    {
        _crowCast = crowCast ?? throw new ArgumentNullException(nameof(crowCast));
        _activator = activator ?? throw new ArgumentNullException(nameof(activator));
    }

    public ValueTask HandleAsync(CrowCastMemberChanged @event, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (@event.Current.Status is CrowCastMemberStatus.Dead or CrowCastMemberStatus.Left)
            _activator.SignalRecovery();
        return ValueTask.CompletedTask;
    }

    public ValueTask HandleAsync(CrowCastCoordinatorChanged @event, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (@event.Current == _crowCast.LocalNode)
            _activator.SignalRecovery();
        return ValueTask.CompletedTask;
    }
}
